package repositories

import (
	"context"
	"errors"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring"
	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring/models"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// GroupRepository stores private interest groups and their catalog items.
type GroupRepository struct {
	groups   *mongo.Collection
	items    *mongo.Collection
	products *mongo.Collection
	audits   *AuditRepository
}

func NewGroupRepository(db *mongo.Database) *GroupRepository {
	return &GroupRepository{
		groups:   db.Collection("interest_groups"),
		items:    db.Collection("interest_group_items"),
		products: db.Collection("product_identities"),
		audits:   NewAuditRepository(db),
	}
}

// CheckProduct reports whether the catalog product exists.
func (r *GroupRepository) CheckProduct(ctx context.Context, productID bson.ObjectID) error {
	err := r.products.FindOne(ctx, bson.M{"_id": productID},
		options.FindOne().SetProjection(bson.M{"_id": 1})).Err()
	if errors.Is(err, mongo.ErrNoDocuments) {
		return monitoring.ErrNotFound
	}
	if err != nil {
		return monitoring.ErrUnavailable
	}
	return nil
}

// InsertGroup saves one group with its creation audit pending entry.
func (r *GroupRepository) InsertGroup(ctx context.Context, group models.Group) error {
	_, err := r.groups.InsertOne(ctx, group)
	return storageError(err)
}

// ListGroups returns the owner groups newest first with their live item count.
func (r *GroupRepository) ListGroups(ctx context.Context, owner bson.ObjectID) ([]models.GroupView, error) {
	cursor, err := r.groups.Aggregate(ctx, mongo.Pipeline{
		bson.D{{Key: "$match", Value: bson.M{"owner_id": owner, "deleted_at": nil}}},
		bson.D{{Key: "$lookup", Value: bson.M{
			"from": "interest_group_items",
			"let":  bson.M{"gid": "$_id"},
			"pipeline": mongo.Pipeline{
				// Query semantics: {deleted_at: nil} matches a missing field or a
				// null value. An aggregation $eq to null misses a missing field.
				bson.D{{Key: "$match", Value: bson.M{
					"$expr":      bson.M{"$eq": bson.A{"$group_id", "$$gid"}},
					"deleted_at": nil,
				}}},
				bson.D{{Key: "$count", Value: "total"}},
			},
			"as": "live_items",
		}}},
		bson.D{{Key: "$addFields", Value: bson.M{"item_count": bson.M{"$ifNull": bson.A{
			bson.M{"$arrayElemAt": bson.A{"$live_items.total", 0}}, 0,
		}}}}},
		bson.D{{Key: "$sort", Value: bson.D{{Key: "created_at", Value: -1}, {Key: "_id", Value: -1}}}},
	})
	if err != nil {
		return nil, monitoring.ErrUnavailable
	}
	var rows []struct {
		models.Group `bson:",inline"`
		ItemCount    int `bson:"item_count"`
	}
	if err := cursor.All(ctx, &rows); err != nil {
		return nil, monitoring.ErrUnavailable
	}
	views := make([]models.GroupView, 0, len(rows))
	for _, row := range rows {
		views = append(views, models.GroupView{Group: row.Group, ItemCount: row.ItemCount})
	}
	return views, nil
}

// GetGroup returns one live owner group.
func (r *GroupRepository) GetGroup(ctx context.Context, owner, id bson.ObjectID) (models.Group, error) {
	var group models.Group
	err := r.groups.FindOne(ctx, bson.M{"_id": id, "owner_id": owner, "deleted_at": nil}).Decode(&group)
	return group, storageError(err)
}

// RenameGroup changes one live group name and appends its rename audit entry.
// The update pipeline reads the previous name server-side, so the audit stays
// correct when two renames race.
func (r *GroupRepository) RenameGroup(ctx context.Context, owner, id bson.ObjectID, name string, now time.Time) (models.Group, error) {
	var group models.Group
	eventKey := "group_rename:" + id.Hex() + ":" + bson.NewObjectID().Hex()
	update := mongo.Pipeline{bson.D{{Key: "$set", Value: bson.M{
		"name":       bson.M{"$literal": name},
		"updated_at": now,
		"pending_audits": bson.M{"$concatArrays": bson.A{
			bson.M{"$ifNull": bson.A{"$pending_audits", bson.A{}}},
			bson.A{bson.M{
				"event_key":   bson.M{"$literal": eventKey},
				"action":      models.AuditActionGroupRename,
				"actor_id":    owner,
				"entity_id":   "$_id",
				"entity_type": models.AuditEntityInterestGroup,
				"time":        now,
				"before":      bson.M{"name": "$name"},
				"after":       bson.M{"name": bson.M{"$literal": name}},
			}},
		}},
	}}}}
	err := r.groups.FindOneAndUpdate(ctx,
		bson.M{"_id": id, "owner_id": owner, "deleted_at": nil},
		update,
		options.FindOneAndUpdate().SetReturnDocument(options.After)).Decode(&group)
	return group, storageError(err)
}

// DeleteGroup marks one live group deleted and appends its deletion audit entry.
func (r *GroupRepository) DeleteGroup(ctx context.Context, owner, id bson.ObjectID, now time.Time) (models.Group, error) {
	var group models.Group
	err := r.groups.FindOneAndUpdate(ctx,
		bson.M{"_id": id, "owner_id": owner, "deleted_at": nil},
		bson.M{
			"$set": bson.M{"deleted_at": now, "updated_at": now},
			"$push": bson.M{"pending_audits": models.PendingAudit{
				EventKey:   auditEventKey(models.AuditActionGroupDelete, id),
				Action:     models.AuditActionGroupDelete,
				ActorID:    owner,
				EntityID:   id,
				EntityType: models.AuditEntityInterestGroup,
				Time:       now,
				Before:     &bson.M{"deleted_at": nil},
				After:      bson.M{"deleted_at": now},
			}},
		},
		options.FindOneAndUpdate().SetReturnDocument(options.After)).Decode(&group)
	return group, storageError(err)
}

// StopGroupItems marks every live item of one group deleted.
func (r *GroupRepository) StopGroupItems(ctx context.Context, owner, groupID bson.ObjectID, now time.Time) error {
	_, err := r.items.UpdateMany(ctx,
		bson.M{"group_id": groupID, "owner_id": owner, "deleted_at": nil},
		bson.M{"$set": bson.M{"deleted_at": now}})
	if err != nil {
		return monitoring.ErrUnavailable
	}
	return nil
}

// RemoveGroupTombstone removes one deleted group after its audit flush.
func (r *GroupRepository) RemoveGroupTombstone(ctx context.Context, owner, id bson.ObjectID) error {
	_, err := r.groups.DeleteOne(ctx, bson.M{"_id": id, "owner_id": owner, "deleted_at": bson.M{"$ne": nil}})
	if err != nil {
		return monitoring.ErrUnavailable
	}
	return nil
}

// RemoveGroupItemTombstones removes the deleted items of one group. An item
// with a pending audit stays, so recovery can still save its audit entry.
func (r *GroupRepository) RemoveGroupItemTombstones(ctx context.Context, owner, groupID bson.ObjectID) error {
	filter := bson.M{"group_id": groupID, "owner_id": owner, "deleted_at": bson.M{"$ne": nil}}
	addNoPendingAudits(filter)
	_, err := r.items.DeleteMany(ctx, filter)
	if err != nil {
		return monitoring.ErrUnavailable
	}
	return nil
}

// RemoveItemTombstone removes one deleted item after its audit flush. An item
// with a pending audit stays, so recovery can still save its audit entry.
func (r *GroupRepository) RemoveItemTombstone(ctx context.Context, owner, itemID bson.ObjectID) error {
	filter := bson.M{"_id": itemID, "owner_id": owner, "deleted_at": bson.M{"$ne": nil}}
	addNoPendingAudits(filter)
	_, err := r.items.DeleteOne(ctx, filter)
	if err != nil {
		return monitoring.ErrUnavailable
	}
	return nil
}

// AddItem saves one live product item. A duplicate live product returns the
// group-duplicate error from the partial unique index.
func (r *GroupRepository) AddItem(ctx context.Context, item models.GroupItem) error {
	_, err := r.items.InsertOne(ctx, item)
	if mongo.IsDuplicateKeyError(err) {
		return monitoring.ErrGroupDuplicate
	}
	return storageError(err)
}

// FindItem returns one live product item of a group.
func (r *GroupRepository) FindItem(ctx context.Context, owner, groupID, productID bson.ObjectID) (models.GroupItem, error) {
	var item models.GroupItem
	err := r.items.FindOne(ctx,
		bson.M{"group_id": groupID, "owner_id": owner, "product_id": productID, "deleted_at": nil}).Decode(&item)
	return item, storageError(err)
}

// RemoveItem marks one live item deleted and appends its removal audit entry.
func (r *GroupRepository) RemoveItem(ctx context.Context, owner bson.ObjectID, item models.GroupItem, now time.Time) (models.GroupItem, error) {
	var removed models.GroupItem
	err := r.items.FindOneAndUpdate(ctx,
		bson.M{"_id": item.ID, "owner_id": owner, "deleted_at": nil},
		bson.M{
			"$set": bson.M{"deleted_at": now},
			"$push": bson.M{"pending_audits": models.PendingAudit{
				EventKey:   auditEventKey(models.AuditActionGroupItemRemove, item.ID),
				Action:     models.AuditActionGroupItemRemove,
				ActorID:    owner,
				EntityID:   item.ID,
				EntityType: models.AuditEntityInterestGroupItem,
				Time:       now,
				Before:     &bson.M{"deleted_at": nil},
				After:      bson.M{"deleted_at": now},
			}},
		},
		options.FindOneAndUpdate().SetReturnDocument(options.After)).Decode(&removed)
	return removed, storageError(err)
}

// ListItems returns the live items of one group joined with product details.
func (r *GroupRepository) ListItems(ctx context.Context, owner, groupID bson.ObjectID) ([]models.GroupItemView, error) {
	cursor, err := r.items.Aggregate(ctx, itemViewPipeline(bson.M{
		"group_id": groupID, "owner_id": owner, "deleted_at": nil,
	}))
	if err != nil {
		return nil, monitoring.ErrUnavailable
	}
	var views []models.GroupItemView
	if err := cursor.All(ctx, &views); err != nil {
		return nil, monitoring.ErrUnavailable
	}
	return views, nil
}

// ItemView returns one item joined with its product details.
func (r *GroupRepository) ItemView(ctx context.Context, owner, itemID bson.ObjectID) (models.GroupItemView, error) {
	cursor, err := r.items.Aggregate(ctx, itemViewPipeline(bson.M{
		"_id": itemID, "owner_id": owner, "deleted_at": nil,
	}))
	if err != nil {
		return models.GroupItemView{}, monitoring.ErrUnavailable
	}
	var views []models.GroupItemView
	if err := cursor.All(ctx, &views); err != nil {
		return models.GroupItemView{}, monitoring.ErrUnavailable
	}
	if len(views) == 0 {
		return models.GroupItemView{}, monitoring.ErrNotFound
	}
	return views[0], nil
}

// FlushGroupAudits saves each pending group audit entry by unique event_key and
// pulls only the entry it saved.
func (r *GroupRepository) FlushGroupAudits(ctx context.Context, owner, groupID bson.ObjectID) error {
	var group struct {
		PendingAudits []models.PendingAudit `bson:"pending_audits"`
	}
	err := r.groups.FindOne(ctx, bson.M{"_id": groupID, "owner_id": owner},
		options.FindOne().SetProjection(bson.M{"pending_audits": 1})).Decode(&group)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return monitoring.ErrNotFound
	}
	if err != nil {
		return monitoring.ErrUnavailable
	}
	return r.flushAudits(ctx, r.groups, owner, groupID, group.PendingAudits)
}

// FlushItemAudits saves each pending item audit entry and pulls the flushed entry.
func (r *GroupRepository) FlushItemAudits(ctx context.Context, owner, itemID bson.ObjectID) error {
	var item struct {
		PendingAudits []models.PendingAudit `bson:"pending_audits"`
	}
	err := r.items.FindOne(ctx, bson.M{"_id": itemID, "owner_id": owner},
		options.FindOne().SetProjection(bson.M{"pending_audits": 1})).Decode(&item)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return monitoring.ErrNotFound
	}
	if err != nil {
		return monitoring.ErrUnavailable
	}
	return r.flushAudits(ctx, r.items, owner, itemID, item.PendingAudits)
}

// FlushGroupItemAudits flushes every pending item audit entry of one group.
func (r *GroupRepository) FlushGroupItemAudits(ctx context.Context, owner, groupID bson.ObjectID) error {
	cursor, err := r.items.Find(ctx, bson.M{
		"group_id": groupID, "owner_id": owner,
		"pending_audits": bson.M{"$exists": true, "$ne": bson.A{}},
	}, options.Find().SetProjection(bson.M{"_id": 1}))
	if err != nil {
		return monitoring.ErrUnavailable
	}
	var items []struct {
		ID bson.ObjectID `bson:"_id"`
	}
	if err := cursor.All(ctx, &items); err != nil {
		return monitoring.ErrUnavailable
	}
	for _, item := range items {
		if err := r.FlushItemAudits(ctx, owner, item.ID); err != nil {
			return err
		}
	}
	return nil
}

// ListOrphanedItems returns every live item whose group is missing or deleted.
// Recovery removes these items after it saves their pending audits, so a
// concurrent group deletion cannot leave a live item without a live group.
func (r *GroupRepository) ListOrphanedItems(ctx context.Context) ([]models.GroupItem, error) {
	cursor, err := r.items.Aggregate(ctx, mongo.Pipeline{
		bson.D{{Key: "$match", Value: bson.M{"deleted_at": nil}}},
		bson.D{{Key: "$lookup", Value: bson.M{
			"from": "interest_groups", "localField": "group_id", "foreignField": "_id", "as": "group",
		}}},
		bson.D{{Key: "$match", Value: bson.M{"$or": bson.A{
			bson.M{"group": bson.A{}},
			bson.M{"group.deleted_at": bson.M{"$ne": nil}},
		}}}},
	})
	if err != nil {
		return nil, monitoring.ErrUnavailable
	}
	var items []models.GroupItem
	if err := cursor.All(ctx, &items); err != nil {
		return nil, monitoring.ErrUnavailable
	}
	return items, nil
}

// DeleteItem removes one orphan item after its audit flush. An item with a
// pending audit stays, so recovery can still save its audit entry.
func (r *GroupRepository) DeleteItem(ctx context.Context, owner, itemID bson.ObjectID) error {
	filter := bson.M{"_id": itemID, "owner_id": owner}
	addNoPendingAudits(filter)
	_, err := r.items.DeleteOne(ctx, filter)
	if err != nil {
		return monitoring.ErrUnavailable
	}
	return nil
}

// addNoPendingAudits adds a condition that keeps a record with an unflushed
// audit entry. A deletion never removes such a record, so no audit is lost.
func addNoPendingAudits(filter bson.M) {
	filter["$or"] = bson.A{
		bson.M{"pending_audits": bson.M{"$exists": false}},
		bson.M{"pending_audits": bson.A{}},
	}
}

func (r *GroupRepository) flushAudits(ctx context.Context, collection *mongo.Collection, owner, id bson.ObjectID, pending []models.PendingAudit) error {
	for _, entry := range pending {
		record := models.AuditRecord{
			ID: bson.NewObjectID(), EventKey: entry.EventKey, ActorID: entry.ActorID,
			Action: entry.Action, EntityID: entry.EntityID, EntityType: entry.EntityType,
			Time: entry.Time, Before: entry.Before, After: entry.After,
		}
		if err := r.audits.Record(ctx, record); err != nil {
			return err
		}
		_, err := collection.UpdateOne(ctx, bson.M{"_id": id, "owner_id": owner},
			bson.M{"$pull": bson.M{"pending_audits": bson.M{"event_key": entry.EventKey}}})
		if err != nil {
			return monitoring.ErrUnavailable
		}
	}
	return nil
}

func itemViewPipeline(match bson.M) mongo.Pipeline {
	return mongo.Pipeline{
		bson.D{{Key: "$match", Value: match}},
		bson.D{{Key: "$lookup", Value: bson.M{
			"from": "product_identities", "localField": "product_id", "foreignField": "_id", "as": "product",
		}}},
		bson.D{{Key: "$unwind", Value: "$product"}},
		bson.D{{Key: "$project", Value: bson.M{
			"product_id": 1,
			"title":      "$product.title_normalized",
			"variant":    "$product.variant.description",
			"packaging":  "$product.packaging.description",
			"added_at":   "$created_at",
		}}},
		bson.D{{Key: "$sort", Value: bson.D{{Key: "added_at", Value: 1}, {Key: "_id", Value: 1}}}},
	}
}

// auditEventKey is the base idempotency key for one group audit action.
func auditEventKey(action string, id bson.ObjectID) string {
	return action + ":" + id.Hex()
}
