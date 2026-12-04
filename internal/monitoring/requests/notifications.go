package requests

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"strconv"

	"github.com/labstack/echo/v5"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// NotificationPath binds one notification ID.
type NotificationPath struct {
	NotificationID string `param:"notificationId" validate:"required,len=24,hexadecimal"`
}

// BindNotificationID returns the validated notification path ID.
func BindNotificationID(c *echo.Context) (bson.ObjectID, error) {
	var path NotificationPath
	if err := echo.BindPathValues(c, &path); err != nil {
		return bson.NilObjectID, echo.ErrBadRequest
	}
	if err := c.Validate(&path); err != nil {
		return bson.NilObjectID, echo.ErrBadRequest
	}
	id, err := bson.ObjectIDFromHex(path.NotificationID)
	if err != nil {
		return bson.NilObjectID, echo.ErrBadRequest
	}
	return id, nil
}

// BindNotificationList returns the unreadOnly flag, opaque cursor, and page
// limit. The binder rejects a repeated or invalid parameter.
func BindNotificationList(c *echo.Context) (bool, string, int, error) {
	query := c.QueryParams()
	unreadOnly := false
	if values, exists := query["unreadOnly"]; exists {
		if len(values) != 1 || (values[0] != "true" && values[0] != "false") {
			return false, "", 0, errRequestFields
		}
		unreadOnly = values[0] == "true"
	}
	limit := 20
	if values, exists := query["limit"]; exists {
		if len(values) != 1 || values[0] == "" {
			return false, "", 0, errRequestFields
		}
		parsed, err := strconv.Atoi(values[0])
		if err != nil || parsed < 1 || parsed > 100 {
			return false, "", 0, errRequestFields
		}
		limit = parsed
	}
	cursor := ""
	if values, exists := query["cursor"]; exists {
		if len(values) != 1 || values[0] == "" {
			return false, "", 0, errRequestFields
		}
		cursor = values[0]
	}
	return unreadOnly, cursor, limit, nil
}

// MarkReadBody is one batch read request. It accepts exactly one of a true
// "all" flag or a nonempty "notificationIds" list. The json tags keep the
// generated OpenAPI request in step with the accepted field names.
type MarkReadBody struct {
	All             bool            `json:"all"`
	NotificationIDs []bson.ObjectID `json:"notificationIds"`
}

// UnmarshalJSON rejects unknown, repeated, trailing, and mixed fields.
func (b *MarkReadBody) UnmarshalJSON(data []byte) error {
	decoder := json.NewDecoder(bytes.NewReader(data))
	open, err := decoder.Token()
	if err != nil || open != json.Delim('{') {
		return errRequestFields
	}
	seen := make(map[string]bool, 2)
	var allRaw, idsRaw json.RawMessage
	var hasAll, hasIDs bool
	for decoder.More() {
		token, err := decoder.Token()
		if err != nil {
			return errRequestFields
		}
		name, ok := token.(string)
		if !ok || seen[name] || (name != "all" && name != "notificationIds") {
			return errRequestFields
		}
		seen[name] = true
		var value json.RawMessage
		if err := decoder.Decode(&value); err != nil {
			return err
		}
		switch name {
		case "all":
			allRaw, hasAll = value, true
		case "notificationIds":
			idsRaw, hasIDs = value, true
		}
	}
	if _, err := decoder.Token(); err != nil {
		return errRequestFields
	}
	var trailing any
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		return errRequestFields
	}

	switch {
	case hasAll == hasIDs:
		return errRequestFields
	case hasAll:
		var value bool
		if err := json.Unmarshal(allRaw, &value); err != nil || !value {
			return errRequestFields
		}
		b.All = true
		return nil
	default:
		var values []string
		if err := json.Unmarshal(idsRaw, &values); err != nil || len(values) == 0 {
			return errRequestFields
		}
		ids := make([]bson.ObjectID, 0, len(values))
		for _, value := range values {
			id, err := bson.ObjectIDFromHex(value)
			if err != nil {
				return errRequestFields
			}
			ids = append(ids, id)
		}
		b.NotificationIDs = ids
		return nil
	}
}
