package api

import (
	"net/http"

	"trailhandoff/internal/model"
)

func (s Coordinator) bindApproval(r *http.Request, in model.ApprovalDraft) (model.Approval, error) {
	return s.Store.BindApproval(r.Context(), in)
}

func (s Coordinator) approval(r *http.Request) (model.Approval, error) {
	return s.Store.Approval(r.Context(), r.PathValue("approval"))
}

func (s Coordinator) approvalDevices(r *http.Request) (model.ApprovalPage, error) {
	limit, err := model.PageSize(r.URL.Query().Get("limit"), 50)
	if err != nil {
		return model.ApprovalPage{}, err
	}
	return s.Store.ApprovalDevices(r.Context(), r.PathValue("approval"), r.URL.Query().Get("cursor"), limit)
}

func (s Coordinator) checkApproval(r *http.Request) (model.ManifestCheck, error) {
	return s.Store.CheckApproval(r.Context(), r.PathValue("approval"))
}

func (s Coordinator) submitApproval(r *http.Request, _ struct{}) (model.SubmittedCutover, error) {
	return s.Store.SubmitApproval(r.Context(), r.PathValue("approval"))
}

func (s Coordinator) abandonApproval(r *http.Request, _ struct{}) (model.Approval, error) {
	return s.Store.AbandonApproval(r.Context(), r.PathValue("approval"))
}
