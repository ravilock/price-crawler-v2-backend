//go:build integration

package repositories

import (
	"context"
	"testing"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring"
	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring/models"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

// TestGroupRepositoryConsecutiveAuditsRecover proves that two consecutive
// renames saved before one flush record two distinct rename audit entries.
func TestGroupRepositoryConsecutiveAuditsRecover(t *testing.T) {
	t.Parallel()
	app, admin := monitoringTestDatabases(t)
	repo := NewGroupRepository(app)
	now := time.Now().UTC().Truncate(time.Millisecond)
	owner, groupID := bson.NewObjectID(), bson.NewObjectID()
	t.Cleanup(func() { cleanupGroup(t, admin, owner, groupID, nil) })

	require.NoError(t, repo.InsertGroup(t.Context(), models.Group{
		ID: groupID, OwnerID: owner, Name: "First", CreatedAt: now, UpdatedAt: now,
		PendingAudits: []models.PendingAudit{{
			EventKey: "group_create:" + groupID.Hex(), Action: models.AuditActionGroupCreate,
			ActorID: owner, EntityID: groupID, EntityType: models.AuditEntityInterestGroup,
			Time: now, After: bson.M{"name": "First"},
		}},
	}))
	require.NoError(t, repo.FlushGroupAudits(t.Context(), owner, groupID))

	_, err := repo.RenameGroup(t.Context(), owner, groupID, "Second", now)
	require.NoError(t, err)
	_, err = repo.RenameGroup(t.Context(), owner, groupID, "Third", now)
	require.NoError(t, err)
	require.NoError(t, repo.FlushGroupAudits(t.Context(), owner, groupID))

	require.Equal(t, int64(1), countAudit(t, app, models.AuditActionGroupCreate, groupID))
	require.Equal(t, int64(2), countAudit(t, app, models.AuditActionGroupRename, groupID))
	require.ElementsMatch(t, []string{"First", "Second"}, renameAuditBefores(t, app, groupID))
}

// TestItemRemovalKeepsPendingAudit proves a tombstone removal and an orphan
// cleanup never drop an unflushed audit entry. The item stays until the audit
// flush succeeds, then the same removal deletes it. This closes the audit-loss
// race in T070 (FR-013).
func TestItemRemovalKeepsPendingAudit(t *testing.T) {
	t.Parallel()
	app, admin := monitoringTestDatabases(t)
	repo := NewGroupRepository(app)
	now := time.Now().UTC().Truncate(time.Millisecond)
	owner, groupID, itemID := bson.NewObjectID(), bson.NewObjectID(), bson.NewObjectID()
	t.Cleanup(func() {
		ctx := context.Background()
		_, _ = admin.Collection("interest_group_items").DeleteMany(ctx, bson.M{"owner_id": owner})
		_, _ = admin.Collection("interest_groups").DeleteMany(ctx, bson.M{"owner_id": owner})
		_, _ = admin.Collection("monitoring_audit").DeleteMany(ctx, bson.M{"actor_id": owner})
	})
	_, err := app.Collection("interest_group_items").InsertOne(t.Context(), models.GroupItem{
		ID: itemID, GroupID: groupID, OwnerID: owner, ProductID: bson.NewObjectID(),
		DeletedAt: &now, CreatedAt: now,
		PendingAudits: []models.PendingAudit{{
			EventKey: "group_item_add:" + itemID.Hex(), Action: models.AuditActionGroupItemAdd,
			ActorID: owner, EntityID: itemID, EntityType: models.AuditEntityInterestGroupItem, Time: now,
		}},
	})
	require.NoError(t, err)

	// A pending audit protects the item from both removal paths.
	require.NoError(t, repo.RemoveItemTombstone(t.Context(), owner, itemID))
	require.EqualValues(t, 1, countCollection(t, app, "interest_group_items", bson.M{"_id": itemID}))
	require.NoError(t, repo.DeleteItem(t.Context(), owner, itemID))
	require.EqualValues(t, 1, countCollection(t, app, "interest_group_items", bson.M{"_id": itemID}))
	require.NoError(t, repo.RemoveGroupItemTombstones(t.Context(), owner, groupID))
	require.EqualValues(t, 1, countCollection(t, app, "interest_group_items", bson.M{"_id": itemID}))

	// After the flush, the item holds no pending audit and the removal succeeds.
	require.NoError(t, repo.FlushItemAudits(t.Context(), owner, itemID))
	require.NoError(t, repo.RemoveItemTombstone(t.Context(), owner, itemID))
	require.Zero(t, countCollection(t, app, "interest_group_items", bson.M{"_id": itemID}))
	require.EqualValues(t, 1, countAudit(t, app, models.AuditActionGroupItemAdd, itemID))
}

// TestGroupRepositoryDuplicateItemAndDelete proves the partial unique index
// rejects a duplicate live product, and deletion removes the group and item
// while the catalog product stays.
func TestGroupRepositoryDuplicateItemAndDelete(t *testing.T) {
	t.Parallel()
	app, admin := monitoringTestDatabases(t)
	repo := NewGroupRepository(app)
	now := time.Now().UTC().Truncate(time.Millisecond)
	owner, groupID, productID := bson.NewObjectID(), bson.NewObjectID(), bson.NewObjectID()
	t.Cleanup(func() { cleanupGroup(t, admin, owner, groupID, []bson.ObjectID{productID}) })

	seedGroupProduct(t, app, productID, now)
	require.NoError(t, repo.InsertGroup(t.Context(), models.Group{
		ID: groupID, OwnerID: owner, Name: "Group", CreatedAt: now, UpdatedAt: now,
	}))

	first := models.GroupItem{ID: bson.NewObjectID(), GroupID: groupID, OwnerID: owner, ProductID: productID, CreatedAt: now}
	require.NoError(t, repo.AddItem(t.Context(), first))
	duplicate := models.GroupItem{ID: bson.NewObjectID(), GroupID: groupID, OwnerID: owner, ProductID: productID, CreatedAt: now}
	require.ErrorIs(t, repo.AddItem(t.Context(), duplicate), monitoring.ErrGroupDuplicate)

	_, err := repo.DeleteGroup(t.Context(), owner, groupID, now)
	require.NoError(t, err)
	require.NoError(t, repo.StopGroupItems(t.Context(), owner, groupID, now))
	require.NoError(t, repo.FlushGroupAudits(t.Context(), owner, groupID))
	require.NoError(t, repo.RemoveGroupItemTombstones(t.Context(), owner, groupID))
	require.NoError(t, repo.RemoveGroupTombstone(t.Context(), owner, groupID))

	var group models.Group
	err = app.Collection("interest_groups").FindOne(t.Context(), bson.M{"_id": groupID}).Decode(&group)
	require.ErrorIs(t, err, mongo.ErrNoDocuments)
	require.Equal(t, int64(0), countCollection(t, app, "interest_group_items", bson.M{"group_id": groupID}))
	require.Equal(t, int64(1), countAudit(t, app, models.AuditActionGroupDelete, groupID))

	// The catalog product stays untouched.
	require.Equal(t, int64(1), countCollection(t, app, "product_identities", bson.M{"_id": productID}))
}

// TestGroupRepositoryListItemCount proves ListGroups counts live items, so the
// list endpoint reports the contract itemCount.
func TestGroupRepositoryListItemCount(t *testing.T) {
	t.Parallel()
	app, admin := monitoringTestDatabases(t)
	repo := NewGroupRepository(app)
	now := time.Now().UTC().Truncate(time.Millisecond)
	owner, groupID := bson.NewObjectID(), bson.NewObjectID()
	members := []bson.ObjectID{bson.NewObjectID(), bson.NewObjectID()}
	t.Cleanup(func() { cleanupGroup(t, admin, owner, groupID, members) })

	for _, productID := range members {
		seedGroupProduct(t, app, productID, now)
	}
	require.NoError(t, repo.InsertGroup(t.Context(), models.Group{
		ID: groupID, OwnerID: owner, Name: "Counted", CreatedAt: now, UpdatedAt: now,
	}))
	for _, productID := range members {
		require.NoError(t, repo.AddItem(t.Context(), models.GroupItem{
			ID: bson.NewObjectID(), GroupID: groupID, OwnerID: owner, ProductID: productID, CreatedAt: now,
		}))
	}

	views, err := repo.ListGroups(t.Context(), owner)
	require.NoError(t, err)
	require.Len(t, views, 1)
	require.Equal(t, 2, views[0].ItemCount, "ListGroups must count live items")

	item, err := repo.FindItem(t.Context(), owner, groupID, members[0])
	require.NoError(t, err)
	_, err = repo.RemoveItem(t.Context(), owner, item, now)
	require.NoError(t, err)
	views, err = repo.ListGroups(t.Context(), owner)
	require.NoError(t, err)
	require.Equal(t, 1, views[0].ItemCount)
}

func seedGroupProduct(t *testing.T, db *mongo.Database, id bson.ObjectID, now time.Time) {
	t.Helper()
	_, err := db.Collection("product_identities").InsertOne(t.Context(), bson.M{
		"_id": id, "title_normalized": "group product " + id.Hex(), "brand": "Brand", "model": "Model",
		"variant":    bson.M{"description": "Black"},
		"packaging":  bson.M{"description": "spool", "unit_count": int32(1)},
		"created_at": now, "updated_at": now,
	})
	require.NoError(t, err)
}

func countAudit(t *testing.T, db *mongo.Database, action string, entityID bson.ObjectID) int64 {
	t.Helper()
	return countCollection(t, db, "monitoring_audit", bson.M{"action": action, "entity_id": entityID})
}

func renameAuditBefores(t *testing.T, db *mongo.Database, entityID bson.ObjectID) []string {
	t.Helper()
	cursor, err := db.Collection("monitoring_audit").Find(t.Context(),
		bson.M{"action": models.AuditActionGroupRename, "entity_id": entityID})
	require.NoError(t, err)
	var rows []struct {
		Before struct {
			Name string `bson:"name"`
		} `bson:"before"`
	}
	require.NoError(t, cursor.All(t.Context(), &rows))
	names := make([]string, 0, len(rows))
	for _, row := range rows {
		names = append(names, row.Before.Name)
	}
	return names
}

func countCollection(t *testing.T, db *mongo.Database, name string, filter bson.M) int64 {
	t.Helper()
	count, err := db.Collection(name).CountDocuments(t.Context(), filter)
	require.NoError(t, err)
	return count
}

func cleanupGroup(t *testing.T, admin *mongo.Database, owner, groupID bson.ObjectID, products []bson.ObjectID) {
	t.Helper()
	ctx := context.Background()
	_, _ = admin.Collection("interest_group_items").DeleteMany(ctx, bson.M{"owner_id": owner})
	_, _ = admin.Collection("interest_groups").DeleteMany(ctx, bson.M{"owner_id": owner})
	_, _ = admin.Collection("monitoring_audit").DeleteMany(ctx, bson.M{"entity_id": groupID})
	if len(products) > 0 {
		_, _ = admin.Collection("product_identities").DeleteMany(ctx, bson.M{"_id": bson.M{"$in": products}})
	}
}
