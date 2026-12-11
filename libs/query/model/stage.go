package model

import (
	"maps"
	"slices"
	"strings"

	"github.com/pkg/errors"
)

// stageA is the part of the filter model the public `filter` parameter
// accepts in this build (02 §2.3.4): each field with its implemented
// operators. Matcher compiles every operator of the field table of
// 02 §2.3.3, and the legacy `pod` parameter uses an internal pod-tuple field
// outside it; the public gate is this table.
var stageA = map[string][]Op{
	"duration":        durationOps,
	"namespace":       {OpEq, OpIn},
	"service":         {OpEq, OpIn},
	"pod":             {OpEq, OpIn},
	"retention_class": {OpEq, OpIn},
	"method":          {OpMatch},
	"error":           {OpEq},
	"trace_id":        {OpEq},
	"request_id":      {OpEq},
}

// StatsGroupings are the /stats groupings this build implements
// (02 §2.9, stage A).
var StatsGroupings = []string{"time", "method", "namespace", "service", "pod"}

// stageAParamOps are the operators the `filter` parameter accepts on a call
// param.
var stageAParamOps = []Op{OpEq}

// CheckImplemented rejects a valid condition that the public `filter`
// parameter does not accept yet. The error text is the 400 detail of
// 02 §2.3.4, followed by what the build accepts instead.
func CheckImplemented(c Condition) error {
	ops, known := stageA[c.Field]
	if !known {
		if _, field := fields[c.Field]; field {
			return errors.Errorf("the field %s is not implemented; the implemented fields are %s and any call param",
				c.Field, strings.Join(slices.Sorted(maps.Keys(stageA)), ", "))
		}
		ops = stageAParamOps
	}
	if !slices.Contains(ops, c.Op) {
		takes := c.Field
		if !known {
			takes = "a call param"
		}
		return errors.Errorf("%s on %s is not implemented; %s takes %s", c.Op, c.Field, takes, joinOps(ops))
	}
	// None and Any are special values with = and != only; with any other
	// operator they are text, which stage A takes (02 §2.3.3).
	if c.Op != OpEq && c.Op != OpNe {
		return nil
	}
	for _, v := range c.Values {
		if v == ValueNone || v == ValueAny {
			return errors.Errorf("the value %s is not implemented", v)
		}
	}
	return nil
}

// FilterCapabilities is the `filter_capabilities` member of /api/v1/config
// (02 §2.3.4): what this build implements of the filter model, `order`, and
// `/stats`.
type FilterCapabilities struct {
	Fields         map[string][]Op `json:"fields"`
	ParamOperators []Op            `json:"param_operators"`
	SpecialValues  []string        `json:"special_values"`
	Orders         []string        `json:"orders"`
	GroupBy        []string        `json:"group_by"`
}

// Capabilities reports the stage this build implements.
func Capabilities() FilterCapabilities {
	fields := make(map[string][]Op, len(stageA))
	for name, ops := range stageA {
		fields[name] = slices.Clone(ops)
	}
	return FilterCapabilities{
		Fields:         fields,
		ParamOperators: slices.Clone(stageAParamOps),
		SpecialValues:  []string{},
		Orders:         orderNames(),
		GroupBy:        slices.Clone(StatsGroupings),
	}
}

func orderNames() []string {
	out := make([]string, len(ImplementedOrders))
	for i, o := range ImplementedOrders {
		out[i] = o.String()
	}
	return out
}

func joinOps(ops []Op) string {
	names := make([]string, len(ops))
	for i, op := range ops {
		names[i] = string(op)
	}
	return strings.Join(names, " or ")
}
