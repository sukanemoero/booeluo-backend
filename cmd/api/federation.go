package main

import (
	"fmt"
	"context"
	"log/slog"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sukanemoero/booeluo-backend/internal/core/config"
	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/modules/aiwire"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/coreclient"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/peertls"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/postgres"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/securityclient"
	"github.com/sukanemoero/booeluo-backend/internal/modules/api"
	"github.com/sukanemoero/booeluo-backend/internal/modules/execution"
)

func peerTransportConfig(t config.PeerTransportConfig, spiffeSAN string) peertls.Config {
	return peertls.Config{
		Mode:              t.TransportMode(),
		ProxyURL:          t.ProxyURL,
		CAFile:            t.CAFile,
		CertFile:          t.CertFile,
		KeyFile:           t.KeyFile,
		ServerName:        t.ServerName,
		RequiredSPIFFESAN: spiffeSAN,
	}
}

// wireFederation binds verified Security (OIDC, delegation, OpenBao) and Core
// clients plus the PostgreSQL execution-snapshot store onto the API role when
// configured. Peer readiness is reported via GET /v1/capabilities and never
// gates process liveness (/health/live).
func wireFederation(cfg *config.Config, pool *pgxpool.Pool, stores *api.Stores, opts *api.Options, log *slog.Logger) error {
	f := cfg.Federation
	opts.AuthMode = f.AuthMode()
	opts.AdminScopes = append([]string(nil), f.OIDC.AdminScopes...)

	if pool != nil {
		stores.CoreSnapshots = postgres.NewCoreSnapshotStore(pool)
		stores.CredentialOps = postgres.NewCredentialOpStore(pool)
	}

	if f.OIDC.Enabled() {
		verifier, err := securityclient.NewOIDCVerifier(securityclient.OIDCConfig{
			Issuer:           f.OIDC.Issuer,
			JWKSURL:          f.OIDC.JWKSURL,
			ExpectedAudience: f.OIDC.Audience,
			AllowedClients:   f.OIDC.AllowedClients,
			RequiredScopes:   f.OIDC.RequiredScopes,
			RequiredACR:      f.OIDC.RequiredACR,
			MaxTokenLifetime: f.OIDC.MaxTokenLifetime,
			JWKSCacheTTL:     f.OIDC.JWKSCacheTTL,
			Transport:        peerTransportConfig(f.OIDC.Transport, ""),
		})
		if err != nil {
			return fmt.Errorf("federation oidc: %w", err)
		}
		opts.TokenVerifier = verifier
		opts.PeerReadiness.SecurityOIDC = verifier.CheckReadiness
		if f.Core.Enabled {
			coreVerifier, err := securityclient.NewOIDCVerifier(securityclient.OIDCConfig{
				Issuer:           f.OIDC.Issuer,
				JWKSURL:          f.OIDC.JWKSURL,
				ExpectedAudience: federation.DefaultSubjectAudience,
				MaxTokenLifetime: f.OIDC.MaxTokenLifetime,
				JWKSCacheTTL:     f.OIDC.JWKSCacheTTL,
				Transport:        peerTransportConfig(f.OIDC.Transport, ""),
			})
			if err != nil {
				return fmt.Errorf("federation core oidc verifier: %w", err)
			}
			opts.CoreTokenVerifier = coreVerifier
		}
	}

	var baoClient *securityclient.OpenBaoClient
	if f.OpenBao.Enabled {
		bao, err := securityclient.NewOpenBaoClient(securityclient.OpenBaoConfig{
			Address:        f.OpenBao.Address,
			CertMount:      f.OpenBao.CertMount,
			CertRole:       f.OpenBao.CertRole,
			KVMount:        f.OpenBao.KVMount,
			KVPrefix:       f.OpenBao.KVPrefix,
			SecretKey:      f.OpenBao.SecretKey,
			AllowedRefs:    f.OpenBao.AllowedRefs,
			PinnedVersions: f.OpenBao.PinnedVersions,
			Transport:      peerTransportConfig(f.OpenBao.Transport, ""),
		})
		if err != nil {
			return fmt.Errorf("federation openbao: %w", err)
		}
		baoClient = bao
		stores.OpenBaoCredentials = securityclient.NewOpenBaoWriter(bao)
		opts.PeerReadiness.SecurityOpenBao = bao.CheckReadiness
	}

	var coreClient *coreclient.Client
	if f.Core.Enabled {
		core, err := coreclient.New(coreclient.Config{
			BaseURL:   f.Core.BaseURL,
			Transport: peerTransportConfig(f.Core.Transport, ""),
		})
		if err != nil {
			return fmt.Errorf("federation core: %w", err)
		}
		coreClient = core
		stores.CoreMedia = core
		if f.IsIntegrated() && pool != nil {
			stores.BudgetAdmin = postgres.NewBudgetAdminStore(pool)
			stores.NativeMediaSource = core
			links := postgres.NewNativeMediaLinkStore(pool)
			stores.NativeMediaLinks = links
			stores.NativeSimilarity = aiwire.NewNativeSimilarity(core,links).Search
			stores.NativeMediaForAsset = links.NativeMediaForAsset
			stores.NativeMediaBinder = core.BindNativeExecutionMedia
			stores.NativeMediaAvailable = func(ctx context.Context)bool{
				caps,err:=core.Capabilities(ctx)
				return err==nil && caps.NativeExecutionMedia
			}
			searchStore := aiwire.NewPostgresCoreSearchStore(postgres.NewCoreSearchStore(pool, aiwire.SnapshotCompatKey))
			stores.CoreSearch = aiwire.NewCoreSearch(aiwire.NewCoreSearchCoreClient(core), searchStore, nil).Search
		}
		opts.PeerReadiness.Core = core.Readiness
	}

	if f.Delegation.Enabled && stores.CoreSnapshots != nil {
		delegator, err := securityclient.NewDelegationClient(securityclient.DelegationConfig{
			Issuer:           f.Delegation.Issuer,
			TokenURL:         f.Delegation.TokenURL,
			JWKSURL:          f.Delegation.JWKSURL,
			ClientID:         f.Delegation.ClientID,
			ExpectedAudience: f.Delegation.ExpectedAudience,
			ExpectedScope:    f.Delegation.ExpectedScope,
			RequiredACR:      f.Delegation.RequiredACR,
			Transport:        peerTransportConfig(f.Delegation.Transport, f.Delegation.RequiredSPIFFESAN),
		})
		if err != nil {
			return fmt.Errorf("federation delegation: %w", err)
		}
		coord, err := execution.NewCoordinator(delegator, coreClient, stores.CoreSnapshots, baoClient, execution.Options{})
		if err != nil {
			return fmt.Errorf("federation execution coordinator: %w", err)
		}
		stores.ExecutionCoordinator = coord
		if f.IsIntegrated() && coreClient != nil && pool != nil {
			searchStore := aiwire.NewPostgresCoreSearchStore(postgres.NewCoreSearchStore(pool, aiwire.SnapshotCompatKey))
			searchExec := aiwire.NewCoreSearchTaskExecutor(coord, postgres.NewCoreSearchTaskStore(pool), f.Delegation.RequiredACR)
			searchExec.EnableImageQueries(postgres.NewNativeMediaLinkStore(pool), coreClient.BindNativeExecutionMedia)
			stores.CoreSearch = aiwire.NewCoreSearch(aiwire.NewCoreSearchCoreClient(coreClient), searchStore, searchExec).Search
		}
		if f.IsIntegrated() && coreClient!=nil && baoClient!=nil {
			policy,err:=aiwire.CoreEndpointPolicy(cfg.Providers.Managed.APIAIManagementConfig)
			if err!=nil{return err}
			opts.CoreProfileRequiredACR=f.Delegation.RequiredACR
			if pool!=nil {
				diagnostics:=aiwire.NewCoreDiagnostics(coreClient,baoClient,postgres.NewCoreRuntimeStatusStore(pool),policy)
				stores.CoreRuntimeStatus=diagnostics.Check
			}
			stores.CoreProfileCompiler=func(snap federation.StoredSnapshot,target string)(jobs.Plan,[]federation.MaterializedBinding,error){
				return aiwire.CompileCoreApplyPlan(snap,target,policy)
			}
			stores.CoreProfileAuthorize=func(ctx context.Context,snap federation.StoredSnapshot)error{
				revisions:=make([]int64,0,len(snap.Snapshot.Revisions))
				for _,rev:=range snap.Snapshot.Revisions{revisions=append(revisions,rev.ID)}
				resp,err:=coreClient.CheckExecutionAuthorization(ctx,coreclient.AuthzCheckRequest{
					SubjectIssuer:snap.SubjectIssuer,SubjectID:snap.SubjectID,RevisionIDs:revisions,JobID:snap.JobID})
				if err!=nil{return federation.ErrCoreUnavailable}
				if !resp.Authorized{return federation.ErrForbidden}
				return nil
			}
		}
	}

	if f.IsIntegrated() {
		log.Info("integrated federation mode enabled (static bearer fallback disabled)",
			"oidc_audience", f.OIDC.Audience,
			"core_enabled", f.Core.Enabled,
			"openbao_enabled", f.OpenBao.Enabled,
			"delegation_enabled", f.Delegation.Enabled)
	}
	return nil
}
