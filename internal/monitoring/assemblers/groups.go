package assemblers

import (
	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring/models"
	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring/responses"
)

func AssembleGroupResponse(view models.GroupView) responses.Group {
	return responses.Group{
		ID: view.Group.ID.Hex(), Name: view.Group.Name, ItemCount: view.ItemCount,
		CreatedAt: view.Group.CreatedAt.UTC(), UpdatedAt: view.Group.UpdatedAt.UTC(),
	}
}

func AssembleGroupsResponse(views []models.GroupView) []responses.Group {
	response := make([]responses.Group, 0, len(views))
	for _, view := range views {
		response = append(response, AssembleGroupResponse(view))
	}
	return response
}

func AssembleGroupDetailResponse(view models.GroupView) responses.GroupDetail {
	return responses.GroupDetail{
		Group: AssembleGroupResponse(view),
		Items: AssembleGroupItemsResponse(view.Items),
	}
}

func AssembleGroupItemResponse(view models.GroupItemView) responses.GroupItem {
	return responses.GroupItem{
		ProductID: view.ProductID.Hex(), Title: view.Title, Variant: view.Variant,
		Packaging: view.Packaging, AddedAt: view.AddedAt.UTC(),
	}
}

func AssembleGroupItemsResponse(views []models.GroupItemView) []responses.GroupItem {
	response := make([]responses.GroupItem, 0, len(views))
	for _, view := range views {
		response = append(response, AssembleGroupItemResponse(view))
	}
	return response
}
