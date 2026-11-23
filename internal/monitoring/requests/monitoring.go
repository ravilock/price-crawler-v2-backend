package requests

import (
	"bytes"
	"encoding/json"
	"errors"
	"mime"
	"net/http"

	"github.com/labstack/echo/v5"
	"go.mongodb.org/mongo-driver/v2/bson"
)

type CreateMonitoring struct {
	ProductID string `json:"productId" validate:"required,len=24,hexadecimal"`
}

type ToggleActive struct {
	Active *bool `json:"active" validate:"required"`
}

type MonitoringPath struct {
	ID string `param:"id" validate:"required,len=24,hexadecimal"`
}

func BindMonitoringID(c *echo.Context) (bson.ObjectID, error) {
	var path MonitoringPath
	if err := echo.BindPathValues(c, &path); err != nil {
		return bson.NilObjectID, echo.ErrBadRequest
	}
	if err := c.Validate(&path); err != nil {
		return bson.NilObjectID, echo.ErrBadRequest
	}
	id, err := bson.ObjectIDFromHex(path.ID)
	if err != nil {
		return bson.NilObjectID, echo.ErrBadRequest
	}
	return id, nil
}

func BindBody(c *echo.Context, request any) error {
	mediaType, _, err := mime.ParseMediaType(c.Request().Header.Get(echo.HeaderContentType))
	if err != nil || mediaType != echo.MIMEApplicationJSON {
		return echo.ErrBadRequest
	}
	c.Request().Body = http.MaxBytesReader(c.Response(), c.Request().Body, 4096)
	if err := echo.BindBody(c, request); err != nil {
		return echo.ErrBadRequest
	}
	return c.Validate(request)
}

func (r *CreateMonitoring) UnmarshalJSON(data []byte) error {
	type plain CreateMonitoring
	return unmarshalSingleField(data, "productId", (*plain)(r))
}

func (r *ToggleActive) UnmarshalJSON(data []byte) error {
	type plain ToggleActive
	return unmarshalSingleField(data, "active", (*plain)(r))
}

var errRequestFields = errors.New("invalid monitoring request fields")

// Echo's default JSON binding accepts repeated fields and case-insensitive names.
// Check the field name and count here, then let encoding/json bind the typed value.
func unmarshalSingleField(data []byte, name string, request any) error {
	decoder := json.NewDecoder(bytes.NewReader(data))
	open, err := decoder.Token()
	if err != nil || open != json.Delim('{') {
		return errRequestFields
	}
	field, err := decoder.Token()
	if err != nil || field != name {
		return errRequestFields
	}
	var value json.RawMessage
	if err := decoder.Decode(&value); err != nil {
		return err
	}
	if decoder.More() {
		return errRequestFields
	}
	return json.Unmarshal(data, request)
}
