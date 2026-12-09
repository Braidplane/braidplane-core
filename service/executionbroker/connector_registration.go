package executionbroker

import (
	"encoding/json"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
)

const connectorUnavailableCode = "connector_unavailable"

func unavailableConnectorResponse(err error) encryptedResponse {
	return encryptedResponse{ErrorCode: connectorUnavailableCode, PublicDetail: xerror.PublicDetail(err)}
}

func (b *Broker) checkConnectorExecution(request queriessvc.ConnectorExecutionRequest) error {
	if b.registry == nil && !request.DataSourceType.IsCustom() {
		return nil
	}
	if err := b.registry.RequireRuntime(request.DataSourceType, request.CredentialsJSON); err != nil {
		return err
	}
	if request.DataSourceType.IsCustom() {
		if request.SinkExecution || !request.Limits.ReadOnly || request.ResourceScope != nil || len(request.Parameters) != 0 {
			return xerror.SourceQueryInvalid().Detail("registered connectors require a read-only source operation")
		}
		return b.registry.ValidateStatement(request.DataSourceType, request.StatementJSON)
	}
	return nil
}

func (b *Broker) checkQueuedGitConnector(kind string, plaintext []byte) error {
	if b.registry == nil {
		return nil
	}
	if isGitLabProposalWrite(kind) {
		return b.registry.Require(model.DataSourceTypeGitlab, "")
	}
	switch kind {
	case kindGitWrite, kindGitDelete, kindDelegatedProjectGitCleanup, kindDelegatedProjectGitLabCleanup, kindGitProposal, kindGitCreationProposal, kindDelegatedGitHubDraft, kindDelegatedGitHubCreation, kindDelegatedGitDraft, kindDelegatedGitCreation, kindGitProposalRefresh, kindDelegatedProposalRefresh, kindGitRepository, kindReviewedBackendBootstrap, kindReviewedBackendCleanup, kindGitSource, kindDelegatedProjectGitSource, kindReviewedBackendSnapshot, kindGitBranchList, kindDelegatedGitBranchList:
		var request struct {
			Auth struct {
				DataSourceType model.DataSourceType `json:"data_source_type"`
			} `json:"auth"`
		}
		if err := json.Unmarshal(plaintext, &request); err != nil {
			return xerror.Wrapf("decode queued Git connector: %w", err)
		}
		return b.registry.Require(request.Auth.DataSourceType, "")
	default:
		return nil
	}
}
