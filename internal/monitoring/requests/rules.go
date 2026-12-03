package requests

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"

	"github.com/labstack/echo/v5"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// CreateRule is one typed rule creation body.
type CreateRule struct {
	Type             string `json:"type"`
	TargetPriceCents *int64 `json:"targetPriceCents"`

	targetPricePresent bool
}

// RulePath binds the monitoring and rule IDs.
type RulePath struct {
	ID     string `param:"id" validate:"required,len=24,hexadecimal"`
	RuleID string `param:"ruleId" validate:"required,len=24,hexadecimal"`
}

// BindRuleIDs returns both validated path IDs.
func BindRuleIDs(c *echo.Context) (bson.ObjectID, bson.ObjectID, error) {
	var path RulePath
	if err := echo.BindPathValues(c, &path); err != nil {
		return bson.NilObjectID, bson.NilObjectID, echo.ErrBadRequest
	}
	if err := c.Validate(&path); err != nil {
		return bson.NilObjectID, bson.NilObjectID, echo.ErrBadRequest
	}
	monitoringID, err := bson.ObjectIDFromHex(path.ID)
	if err != nil {
		return bson.NilObjectID, bson.NilObjectID, echo.ErrBadRequest
	}
	ruleID, err := bson.ObjectIDFromHex(path.RuleID)
	if err != nil {
		return bson.NilObjectID, bson.NilObjectID, echo.ErrBadRequest
	}
	return monitoringID, ruleID, nil
}

// Valid reports whether the rule fields form one allowed rule type.
func (r CreateRule) Valid() bool {
	switch r.Type {
	case "target_price":
		return r.TargetPriceCents != nil && *r.TargetPriceCents > 0
	case "any_drop":
		return !r.targetPricePresent
	default:
		return false
	}
}

var errRuleFields = errors.New("invalid rule request fields")

// UnmarshalJSON rejects unknown, repeated, and trailing fields.
func (r *CreateRule) UnmarshalJSON(data []byte) error {
	if err := checkObjectFields(data, map[string]bool{"type": true, "targetPriceCents": true}); err != nil {
		return err
	}
	type plain CreateRule
	var value plain
	if err := json.Unmarshal(data, &value); err != nil {
		return err
	}
	*r = CreateRule(value)
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		return err
	}
	_, r.targetPricePresent = fields["targetPriceCents"]
	return nil
}

func checkObjectFields(data []byte, allowed map[string]bool) error {
	decoder := json.NewDecoder(bytes.NewReader(data))
	open, err := decoder.Token()
	if err != nil || open != json.Delim('{') {
		return errRuleFields
	}
	seen := make(map[string]bool, len(allowed))
	for decoder.More() {
		token, err := decoder.Token()
		if err != nil {
			return errRuleFields
		}
		name, ok := token.(string)
		if !ok || !allowed[name] || seen[name] {
			return errRuleFields
		}
		seen[name] = true
		var value json.RawMessage
		if err := decoder.Decode(&value); err != nil {
			return err
		}
	}
	if _, err := decoder.Token(); err != nil {
		return errRuleFields
	}
	var trailing any
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		return errRuleFields
	}
	return nil
}
