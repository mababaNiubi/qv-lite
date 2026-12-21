package engine

import (
	"fmt"
	"math"
	"strings"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/columncodec"
	"github.com/mababaNiubi/variant"
)

// 本文件在查询扫描开始前校验并预编译 Filter：
//   - 定长标量表（Float64 / Int64 / Bool）且 Field == "" 时直接编译成原生数值比较闭包，
//     避免对被过滤掉的行做 variant.Variant 装箱。
//   - String 表且 Field == "" 时直接比较原生 string。
//   - Unknown / Structure 表解包为 variant.Variant 后按点号路径逐层 MapGet；
//     缺失字段或中间节点非 map 均视为不匹配返回 (false, nil)，不中止查询。

func validCompareOp(op ConditionOperator) bool {
	switch op {
	case OpEqual, OpNotEqual, OpGreaterThan, OpGreaterThanOrEqual, OpLessThan, OpLessThanOrEqual:
		return true
	default:
		return false
	}
}

func isEqualityOp(op ConditionOperator) bool {
	return op == OpEqual || op == OpNotEqual
}

func numericTargetFloat(v variant.Variant) (float64, bool) {
	switch v.Type() {
	case variant.TypeFloat64:
		f, err := v.AsFloat64()
		return f, err == nil
	case variant.TypeInt64:
		i, err := v.AsInt64()
		return float64(i), err == nil
	case variant.TypeUInt64:
		u, err := v.AsUInt64()
		return float64(u), err == nil
	default:
		return 0, false
	}
}

func compareFloat64(a float64, op ConditionOperator, b float64) bool {
	switch op {
	case OpEqual:
		return a == b
	case OpNotEqual:
		return a != b
	case OpGreaterThan:
		return a > b
	case OpGreaterThanOrEqual:
		return a >= b
	case OpLessThan:
		return a < b
	case OpLessThanOrEqual:
		return a <= b
	default:
		return false
	}
}

func compareInt64WithVariant(a int64, op ConditionOperator, v variant.Variant) (func(int64) bool, error) {
	switch v.Type() {
	case variant.TypeInt64:
		b, _ := v.AsInt64()
		return func(x int64) bool {
			switch op {
			case OpEqual:
				return x == b
			case OpNotEqual:
				return x != b
			case OpGreaterThan:
				return x > b
			case OpGreaterThanOrEqual:
				return x >= b
			case OpLessThan:
				return x < b
			case OpLessThanOrEqual:
				return x <= b
			default:
				return false
			}
		}, nil
	case variant.TypeUInt64:
		u, _ := v.AsUInt64()
		return func(x int64) bool {
			if x < 0 {
				return op == OpNotEqual || op == OpLessThan || op == OpLessThanOrEqual
			}
			ux := uint64(x)
			switch op {
			case OpEqual:
				return ux == u
			case OpNotEqual:
				return ux != u
			case OpGreaterThan:
				return ux > u
			case OpGreaterThanOrEqual:
				return ux >= u
			case OpLessThan:
				return ux < u
			case OpLessThanOrEqual:
				return ux <= u
			default:
				return false
			}
		}, nil
	case variant.TypeFloat64:
		b, _ := v.AsFloat64()
		return func(x int64) bool {
			return compareFloat64(float64(x), op, b)
		}, nil
	default:
		if !isEqualityOp(op) {
			return nil, fmt.Errorf("%w: cannot compare int64 with %v using %q", ErrInvalidCondition, v.Type(), op)
		}
		return func(x int64) bool {
			if op == OpEqual {
				return false
			}
			return true
		}, nil
	}
}

func compileWordFilter(f Filter, kind columncodec.Kind) (func(uint64) (bool, error), error) {
	if f == nil {
		return nil, nil
	}
	fn, err := compileWordPredicate(f, kind)
	if err != nil {
		return nil, err
	}
	return func(w uint64) (bool, error) {
		return fn(w), nil
	}, nil
}

func compileWordPredicate(f Filter, kind columncodec.Kind) (func(uint64) bool, error) {
	switch c := f.(type) {
	case Condition:
		if !validCompareOp(c.Operator) {
			return nil, fmt.Errorf("%w: unknown operator %q", ErrInvalidCondition, c.Operator)
		}
		if c.Field != "" {
			// 标量表没有子字段：直接返回永不匹配。
			return func(uint64) bool { return false }, nil
		}
		switch kind {
		case columncodec.Float64:
			if target, ok := numericTargetFloat(c.Value); ok {
				op := c.Operator
				return func(w uint64) bool {
					return compareFloat64(math.Float64frombits(w), op, target)
				}, nil
			}
			if !isEqualityOp(c.Operator) {
				return nil, fmt.Errorf("%w: cannot compare float64 with %v using %q", ErrInvalidCondition, c.Value.Type(), c.Operator)
			}
			res := c.Operator == OpNotEqual
			return func(uint64) bool { return res }, nil
		case columncodec.Int64:
			cmpFn, err := compareInt64WithVariant(0, c.Operator, c.Value)
			if err != nil {
				return nil, err
			}
			return func(w uint64) bool {
				return cmpFn(int64(w))
			}, nil
		case columncodec.Bool:
			if !isEqualityOp(c.Operator) {
				return nil, fmt.Errorf("%w: bool only supports = and !=, got %q", ErrInvalidCondition, c.Operator)
			}
			if c.Value.Type() != variant.TypeBool {
				res := c.Operator == OpNotEqual
				return func(uint64) bool { return res }, nil
			}
			want, _ := c.Value.AsBool()
			var wantWord uint64
			if want {
				wantWord = 1
			}
			if c.Operator == OpEqual {
				return func(w uint64) bool { return (w != 0) == (wantWord != 0) }, nil
			}
			return func(w uint64) bool { return (w != 0) != (wantWord != 0) }, nil
		default:
			return nil, fmt.Errorf("%w: unsupported scalar kind %d", ErrInvalidCondition, kind)
		}
	case LogicalCondition:
		return compileLogicalWord(c, kind)
	default:
		return nil, fmt.Errorf("%w: unknown filter type %T", ErrInvalidCondition, f)
	}
}

func compileLogicalWord(lc LogicalCondition, kind columncodec.Kind) (func(uint64) bool, error) {
	if len(lc.Conds) == 0 {
		return nil, fmt.Errorf("%w: empty logical condition", ErrInvalidCondition)
	}
	switch lc.Op {
	case LogicalNot:
		if len(lc.Conds) != 1 {
			return nil, fmt.Errorf("%w: not requires exactly 1 sub-condition, got %d", ErrInvalidCondition, len(lc.Conds))
		}
		sub, err := compileWordPredicate(lc.Conds[0], kind)
		if err != nil {
			return nil, err
		}
		return func(w uint64) bool { return !sub(w) }, nil
	case LogicalAnd:
		subs := make([]func(uint64) bool, len(lc.Conds))
		for i, sc := range lc.Conds {
			fn, err := compileWordPredicate(sc, kind)
			if err != nil {
				return nil, err
			}
			subs[i] = fn
		}
		return func(w uint64) bool {
			for _, fn := range subs {
				if !fn(w) {
					return false
				}
			}
			return true
		}, nil
	case LogicalOr:
		subs := make([]func(uint64) bool, len(lc.Conds))
		for i, sc := range lc.Conds {
			fn, err := compileWordPredicate(sc, kind)
			if err != nil {
				return nil, err
			}
			subs[i] = fn
		}
		return func(w uint64) bool {
			for _, fn := range subs {
				if fn(w) {
					return true
				}
			}
			return false
		}, nil
	default:
		return nil, fmt.Errorf("%w: unknown logical operator %q", ErrInvalidCondition, lc.Op)
	}
}

func compilePayloadFilter(f Filter, kind columncodec.Kind) (func(string, *tableSchema) (bool, error), error) {
	if f == nil {
		return nil, nil
	}
	if kind == columncodec.String {
		fn, err := compileStringPredicate(f)
		if err != nil {
			return nil, err
		}
		return func(s string, _ *tableSchema) (bool, error) {
			return fn(s), nil
		}, nil
	}
	vf, err := compileVariantPredicate(f)
	if err != nil {
		return nil, err
	}
	return func(raw string, schema *tableSchema) (bool, error) {
		val, err := unpackTableValue(schema, raw)
		if err != nil {
			return false, err
		}
		return vf(val)
	}, nil
}

func compileStringPredicate(f Filter) (func(string) bool, error) {
	switch c := f.(type) {
	case Condition:
		if !validCompareOp(c.Operator) {
			return nil, fmt.Errorf("%w: unknown operator %q", ErrInvalidCondition, c.Operator)
		}
		if !isEqualityOp(c.Operator) {
			return nil, fmt.Errorf("%w: string only supports = and !=, got %q", ErrInvalidCondition, c.Operator)
		}
		if c.Field != "" {
			return func(string) bool { return false }, nil
		}
		if c.Value.Type() != variant.TypeString {
			res := c.Operator == OpNotEqual
			return func(string) bool { return res }, nil
		}
		want := c.Value.AsString()
		if c.Operator == OpEqual {
			return func(s string) bool { return s == want }, nil
		}
		return func(s string) bool { return s != want }, nil
	case LogicalCondition:
		if len(c.Conds) == 0 {
			return nil, fmt.Errorf("%w: empty logical condition", ErrInvalidCondition)
		}
		switch c.Op {
		case LogicalNot:
			if len(c.Conds) != 1 {
				return nil, fmt.Errorf("%w: not requires exactly 1 sub-condition, got %d", ErrInvalidCondition, len(c.Conds))
			}
			sub, err := compileStringPredicate(c.Conds[0])
			if err != nil {
				return nil, err
			}
			return func(s string) bool { return !sub(s) }, nil
		case LogicalAnd:
			subs := make([]func(string) bool, len(c.Conds))
			for i, sc := range c.Conds {
				fn, err := compileStringPredicate(sc)
				if err != nil {
					return nil, err
				}
				subs[i] = fn
			}
			return func(s string) bool {
				for _, fn := range subs {
					if !fn(s) {
						return false
					}
				}
				return true
			}, nil
		case LogicalOr:
			subs := make([]func(string) bool, len(c.Conds))
			for i, sc := range c.Conds {
				fn, err := compileStringPredicate(sc)
				if err != nil {
					return nil, err
				}
				subs[i] = fn
			}
			return func(s string) bool {
				for _, fn := range subs {
					if fn(s) {
						return true
					}
				}
				return false
			}, nil
		default:
			return nil, fmt.Errorf("%w: unknown logical operator %q", ErrInvalidCondition, c.Op)
		}
	default:
		return nil, fmt.Errorf("%w: unknown filter type %T", ErrInvalidCondition, f)
	}
}

func compileVariantPredicate(f Filter) (func(variant.Variant) (bool, error), error) {
	switch c := f.(type) {
	case Condition:
		if !validCompareOp(c.Operator) {
			return nil, fmt.Errorf("%w: unknown operator %q", ErrInvalidCondition, c.Operator)
		}
		if c.Field == "" {
			cond := c
			return func(v variant.Variant) (bool, error) {
				return compareVariantValue(cond.Operator, v, cond.Value)
			}, nil
		}
		parts := strings.Split(c.Field, ".")
		op := c.Operator
		rhs := c.Value
		return func(v variant.Variant) (bool, error) {
			cur := v
			for _, part := range parts {
				if cur.Type() != variant.TypeMap {
					return false, nil
				}
				next, exists := cur.MapGet(part)
				if !exists {
					return false, nil
				}
				cur = next
			}
			return compareVariantValue(op, cur, rhs)
		}, nil
	case LogicalCondition:
		if len(c.Conds) == 0 {
			return nil, fmt.Errorf("%w: empty logical condition", ErrInvalidCondition)
		}
		switch c.Op {
		case LogicalNot:
			if len(c.Conds) != 1 {
				return nil, fmt.Errorf("%w: not requires exactly 1 sub-condition, got %d", ErrInvalidCondition, len(c.Conds))
			}
			sub, err := compileVariantPredicate(c.Conds[0])
			if err != nil {
				return nil, err
			}
			return func(v variant.Variant) (bool, error) {
				ok, err := sub(v)
				return !ok, err
			}, nil
		case LogicalAnd:
			subs := make([]func(variant.Variant) (bool, error), len(c.Conds))
			for i, sc := range c.Conds {
				fn, err := compileVariantPredicate(sc)
				if err != nil {
					return nil, err
				}
				subs[i] = fn
			}
			return func(v variant.Variant) (bool, error) {
				for _, fn := range subs {
					ok, err := fn(v)
					if err != nil || !ok {
						return false, err
					}
				}
				return true, nil
			}, nil
		case LogicalOr:
			subs := make([]func(variant.Variant) (bool, error), len(c.Conds))
			for i, sc := range c.Conds {
				fn, err := compileVariantPredicate(sc)
				if err != nil {
					return nil, err
				}
				subs[i] = fn
			}
			return func(v variant.Variant) (bool, error) {
				for _, fn := range subs {
					ok, err := fn(v)
					if err != nil {
						return false, err
					}
					if ok {
						return true, nil
					}
				}
				return false, nil
			}, nil
		default:
			return nil, fmt.Errorf("%w: unknown logical operator %q", ErrInvalidCondition, c.Op)
		}
	default:
		return nil, fmt.Errorf("%w: unknown filter type %T", ErrInvalidCondition, f)
	}
}

func compareVariantValue(op ConditionOperator, lhs, rhs variant.Variant) (bool, error) {
	if lhs.Type() == variant.TypeString || lhs.Type() == variant.TypeBool ||
		lhs.Type() == variant.TypeList || lhs.Type() == variant.TypeMap || lhs.Type() == variant.TypeEmpty {
		switch op {
		case OpEqual:
			return lhs.IsEqual(rhs), nil
		case OpNotEqual:
			return !lhs.IsEqual(rhs), nil
		default:
			// 动态表 / 结构表可能混存字符串、布尔或空值；当右值是数值时视为不匹配跳过该点，否则报非法操作符。
			if isNumericVariant(rhs) {
				return false, nil
			}
			return false, fmt.Errorf("%w: operator %q not supported for %v", ErrInvalidCondition, op, lhs.Type())
		}
	}
	if !isNumericVariant(rhs) {
		switch op {
		case OpEqual:
			return false, nil
		case OpNotEqual:
			return true, nil
		default:
			return false, fmt.Errorf("%w: cannot compare %v with %v using %q", ErrInvalidCondition, lhs.Type(), rhs.Type(), op)
		}
	}
	return lhs.CompareNumberBySymbol(rhs, string(op))
}

func isNumericVariant(v variant.Variant) bool {
	switch v.Type() {
	case variant.TypeInt64, variant.TypeUInt64, variant.TypeFloat64:
		return true
	default:
		return false
	}
}
