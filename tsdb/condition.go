package tsdb

import (
	"fmt"
	"strings"

	"github.com/mababaNiubi/variant"
)

// ConditionOperator is the comparison operator of a Condition.
type ConditionOperator string

// ConditionFilter evaluates one point's value. It returns false to filter the
// point out, and an error when the value cannot be compared.
type ConditionFilter func(v variant.Variant) (bool, error)

// Condition operators: equality and ordering comparisons.
const (
	OpNotEqual           ConditionOperator = "!="
	OpEqual              ConditionOperator = "="
	OpGreaterThan        ConditionOperator = ">"
	OpGreaterThanOrEqual ConditionOperator = ">="
	OpLessThan           ConditionOperator = "<"
	OpLessThanOrEqual    ConditionOperator = "<="
)

// LogicalOperator combines the sub-conditions of a LogicalCondition.
type LogicalOperator string

// Logical condition operators.
const (
	LogicalAnd LogicalOperator = "and"
	LogicalOr  LogicalOperator = "or"
)

// Condition filters points by comparing one column against Value.
type Condition struct {
	// ColumnAttributeName is the name of the column to evaluate, dotted for
	// structured values (e.g. "sensor.temp").
	ColumnAttributeName string
	// Operator is the condition operator (e.g., "=", ">", "<").
	Operator ConditionOperator
	// Value is the value the column is compared against.
	Value variant.Variant
}

// LogicalCondition combines sub-conditions (Condition or LogicalCondition)
// with LogicalAnd or LogicalOr. An empty Cond is an error.
type LogicalCondition struct {
	// Op is the logical operator.
	Op LogicalOperator
	// Cond holds the sub-conditions.
	Cond []any
}

// CompareValue applies cond to columnValue. Only equality and inequality are
// defined for strings, lists and maps; numbers support every operator.
func CompareValue(cond Condition, columnValue variant.Variant) (bool, error) {
	if columnValue.Type() == variant.TypeString || columnValue.Type() == variant.TypeList || columnValue.Type() == variant.TypeMap {
		switch cond.Operator {
		case OpEqual:
			return columnValue.IsEqual(cond.Value), nil
		case OpNotEqual:
			return !columnValue.IsEqual(cond.Value), nil
		default:
			return false, fmt.Errorf("invalid operator: %s", cond.Operator)
		}
	}
	return columnValue.CompareNumberBySymbol(cond.Value, string(cond.Operator))
}

// CompileCondition pre-compiles a condition into an evaluator function,
// hoisting the type switch and pre-splitting column attribute names
// so that per-point evaluation only does the essential work.
func CompileCondition(cond any) ConditionFilter {
	if cond == nil {
		return func(v variant.Variant) (bool, error) { return true, nil }
	}
	switch c := cond.(type) {
	case Condition:
		parts := strings.Split(c.ColumnAttributeName, ".")
		if len(parts) == 1 && parts[0] == "" {
			return func(v variant.Variant) (bool, error) {
				if v.Type() != variant.TypeMap {
					return CompareValue(c, v)
				}
				return false, fmt.Errorf("%w: %q", ErrorColumnNotFound, parts[0])
			}
		}
		return func(v variant.Variant) (bool, error) {
			return evalCompiledCondition(c, parts, v)
		}
	case LogicalCondition:
		return compileLogical(c)
	default:
		return func(v variant.Variant) (bool, error) {
			return false, fmt.Errorf("invalid condition type: %T", cond)
		}
	}
}

// compileLogical compiles the sub-conditions and returns the AND/OR evaluator.
func compileLogical(logicalCond LogicalCondition) ConditionFilter {
	if len(logicalCond.Cond) == 0 {
		return func(variant.Variant) (bool, error) { return false, ErrorEmptyLogicalCondition }
	}
	compiled := make([]func(variant.Variant) (bool, error), len(logicalCond.Cond))
	for i, sub := range logicalCond.Cond {
		compiled[i] = CompileCondition(sub)
	}
	switch logicalCond.Op {
	case LogicalAnd:
		return func(v variant.Variant) (bool, error) {
			for _, fn := range compiled {
				ok, err := fn(v)
				if err != nil || !ok {
					return false, err
				}
			}
			return true, nil
		}
	case LogicalOr:
		return func(v variant.Variant) (bool, error) {
			for _, fn := range compiled {
				ok, err := fn(v)
				if err != nil {
					return false, err
				}
				if ok {
					return true, nil
				}
			}
			return false, nil
		}
	default:
		return func(variant.Variant) (bool, error) {
			return false, fmt.Errorf("unknown logical operator: %s", logicalCond.Op)
		}
	}
}

// evalCompiledCondition walks the dotted column path and compares the leaf
// value; a missing column is reported as ErrorColumnNotFound.
func evalCompiledCondition(cond Condition, parts []string, data variant.Variant) (bool, error) {
	for i := range parts {
		columnValue, exists := data.MapGet(parts[i])
		if !exists {
			return false, fmt.Errorf("%w: %q", ErrorColumnNotFound, parts[i])
		}
		if columnValue.Type() == variant.TypeMap {
			data = columnValue
			continue
		}
		return CompareValue(cond, columnValue)
	}
	return false, nil
}
