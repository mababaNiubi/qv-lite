package tsdb

import (
	"github.com/mababaNiubi/variant"
	"testing"
)

// TestCompareValue covers comparison logic for different value types.
func TestCompareValue(t *testing.T) {
	tests := []struct {
		name        string
		cond        Condition
		columnValue variant.Variant
		want        bool
		wantErr     bool
	}{
		// String type tests
		{
			name:        "string equal",
			cond:        Condition{Operator: OpEqual, Value: variant.NewString("test")},
			columnValue: variant.NewString("test"),
			want:        true,
			wantErr:     false,
		},
		{
			name:        "string not equal",
			cond:        Condition{Operator: OpNotEqual, Value: variant.NewString("other")},
			columnValue: variant.NewString("test"),
			want:        true,
			wantErr:     false,
		},
		{
			name:        "string invalid operator (>)",
			cond:        Condition{Operator: OpGreaterThan, Value: variant.NewString("b")},
			columnValue: variant.NewString("a"),
			want:        false,
			wantErr:     true,
		},

		// Integer type tests
		{
			name:        "int equal",
			cond:        Condition{Operator: OpEqual, Value: variant.NewInt(10)},
			columnValue: variant.NewInt(10),
			want:        true,
			wantErr:     false,
		},
		{
			name:        "int greater than",
			cond:        Condition{Operator: OpGreaterThan, Value: variant.NewInt(5)},
			columnValue: variant.NewInt(10),
			want:        true,
			wantErr:     false,
		},
		{
			name:        "int less than or equal",
			cond:        Condition{Operator: OpLessThanOrEqual, Value: variant.NewInt(10)},
			columnValue: variant.NewInt(10),
			want:        true,
			wantErr:     false,
		},

		// Float type tests
		{
			name:        "float not equal",
			cond:        Condition{Operator: OpNotEqual, Value: variant.New(3.14)},
			columnValue: variant.New(2.71),
			want:        true,
			wantErr:     false,
		},
		{
			name:        "float less than",
			cond:        Condition{Operator: OpLessThan, Value: variant.New(5.0)},
			columnValue: variant.New(3.0),
			want:        true,
			wantErr:     false,
		},

		// List type tests
		{
			name:        "list equal",
			cond:        Condition{Operator: OpEqual, Value: variant.New([]variant.Variant{variant.NewInt(1), variant.NewInt(2)})},
			columnValue: variant.New([]variant.Variant{variant.NewInt(1), variant.NewInt(2)}),
			want:        true,
			wantErr:     false,
		},
		{
			name:        "list invalid operator (>=)",
			cond:        Condition{Operator: OpGreaterThanOrEqual, Value: variant.New([]variant.Variant{})},
			columnValue: variant.New([]variant.Variant{}),
			want:        false,
			wantErr:     true,
		},

		// Map type tests
		{
			name:        "map not equal",
			cond:        Condition{Operator: OpNotEqual, Value: variant.New(map[string]variant.Variant{"k": variant.NewInt(1)})},
			columnValue: variant.New(map[string]variant.Variant{"k": variant.NewInt(2)}),
			want:        true,
			wantErr:     false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := CompareValue(tt.cond, tt.columnValue)
			if (err != nil) != tt.wantErr {
				t.Errorf("CompareValue() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
			if got != tt.want {
				t.Errorf("CompareValue() = %v, want %v", got, tt.want)
			}
		})
	}
}

// TestCompiledCondition covers column name resolution and value retrieval
// through the compiled filter, which is the path queries use.
func TestCompiledCondition(t *testing.T) {
	// Prepare test data.
	flatMap := variant.New(map[string]variant.Variant{
		"age":   variant.NewInt(25),
		"score": variant.New(85.5),
		"name":  variant.NewString("Alice"),
	})
	nestedMap := variant.New(map[string]variant.Variant{
		"user": variant.New(map[string]variant.Variant{
			"profile": variant.New(map[string]variant.Variant{
				"height": variant.NewInt(175),
			}),
		}),
	})
	nonMapData := variant.NewInt(50) // Non-map type data.

	tests := []struct {
		name    string
		cond    Condition
		data    variant.Variant
		want    bool
		wantErr bool
	}{
		{
			name:    "flat map column exists (equal)",
			cond:    Condition{ColumnAttributeName: "age", Operator: OpEqual, Value: variant.NewInt(25)},
			data:    flatMap,
			want:    true,
			wantErr: false,
		},
		{
			name:    "flat map column exists (greater than)",
			cond:    Condition{ColumnAttributeName: "score", Operator: OpGreaterThan, Value: variant.New(80.0)},
			data:    flatMap,
			want:    true,
			wantErr: false,
		},
		{
			name:    "column not found in map",
			cond:    Condition{ColumnAttributeName: "email", Operator: OpEqual, Value: variant.NewString("a@x.com")},
			data:    flatMap,
			want:    false,
			wantErr: true,
		},
		{
			name:    "nested column (user.profile.height)",
			cond:    Condition{ColumnAttributeName: "user.profile.height", Operator: OpLessThan, Value: variant.NewInt(180)},
			data:    nestedMap,
			want:    true,
			wantErr: false,
		},
		{
			name:    "empty column name with non-map data",
			cond:    Condition{ColumnAttributeName: "", Operator: OpGreaterThan, Value: variant.NewInt(40)},
			data:    nonMapData, // Compare data directly (50 > 40).
			want:    true,
			wantErr: false,
		},
		{
			name:    "empty column name with map data (key not exists)",
			cond:    Condition{ColumnAttributeName: "", Operator: OpEqual, Value: variant.NewInt(0)},
			data:    flatMap, // Attempt to get key="" (does not exist).
			want:    false,
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := CompileCondition(tt.cond)(tt.data)
			if (err != nil) != tt.wantErr {
				t.Errorf("CompileCondition() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
			if got != tt.want {
				t.Errorf("CompileCondition() = %v, want %v", got, tt.want)
			}
		})
	}
}

// TestCompiledLogicalCondition covers AND/OR logic and nested conditions.
func TestCompiledLogicalCondition(t *testing.T) {
	// Define base conditions.
	condAge25 := Condition{ColumnAttributeName: "age", Operator: OpEqual, Value: variant.NewInt(25)}
	condNameAlice := Condition{ColumnAttributeName: "name", Operator: OpEqual, Value: variant.NewString("Alice")}
	condScorePass := Condition{ColumnAttributeName: "score", Operator: OpGreaterThan, Value: variant.NewInt(60)}
	condInvalid := Condition{ColumnAttributeName: "invalid_col", Operator: OpEqual, Value: variant.NewInt(0)} // Non-existent column.

	// Test data.
	data := variant.New(map[string]variant.Variant{
		"age":   variant.NewInt(25),
		"name":  variant.NewString("Alice"),
		"score": variant.NewInt(80),
	})

	// Nested logical conditions.
	nestedOr := LogicalCondition{
		Op: LogicalOr,
		Cond: []any{
			Condition{ColumnAttributeName: "score", Operator: OpLessThan, Value: variant.NewInt(50)}, // false
			Condition{ColumnAttributeName: "age", Operator: OpEqual, Value: variant.NewInt(25)},      // true
		},
	}
	nestedAnd := LogicalCondition{
		Op: LogicalAnd,
		Cond: []any{
			condAge25,     // true
			nestedOr,      // true
			condScorePass, // true
		},
	}

	tests := []struct {
		name        string
		logicalCond LogicalCondition
		data        variant.Variant
		want        bool
		wantErr     bool
	}{
		{
			name: "AND: all conditions true",
			logicalCond: LogicalCondition{
				Op:   LogicalAnd,
				Cond: []any{condAge25, condNameAlice, condScorePass},
			},
			data:    data,
			want:    true,
			wantErr: false,
		},
		{
			name: "AND: one condition false",
			logicalCond: LogicalCondition{
				Op: LogicalAnd,
				Cond: []any{
					condAge25,
					Condition{ColumnAttributeName: "name", Operator: OpEqual, Value: variant.NewString("Bob")}, // false
					condScorePass,
				},
			},
			data:    data,
			want:    false,
			wantErr: false,
		},
		{
			name: "AND: with error condition",
			logicalCond: LogicalCondition{
				Op:   LogicalAnd,
				Cond: []any{condAge25, condInvalid},
			},
			data:    data,
			want:    false,
			wantErr: true,
		},
		{
			name: "OR: one condition true",
			logicalCond: LogicalCondition{
				Op: LogicalOr,
				Cond: []any{
					Condition{ColumnAttributeName: "age", Operator: OpEqual, Value: variant.NewInt(30)}, // false
					condNameAlice, // true
					Condition{ColumnAttributeName: "score", Operator: OpLessThan, Value: variant.NewInt(50)}, // false
				},
			},
			data:    data,
			want:    true,
			wantErr: false,
		},
		{
			name: "OR: all conditions false",
			logicalCond: LogicalCondition{
				Op: LogicalOr,
				Cond: []any{
					Condition{ColumnAttributeName: "age", Operator: OpEqual, Value: variant.NewInt(30)},
					Condition{ColumnAttributeName: "name", Operator: OpEqual, Value: variant.NewString("Bob")},
				},
			},
			data:    data,
			want:    false,
			wantErr: false,
		},
		{
			name: "OR: with error condition",
			logicalCond: LogicalCondition{
				Op:   LogicalOr,
				Cond: []any{condInvalid, condNameAlice},
			},
			data:    data,
			want:    false,
			wantErr: true,
		},
		{
			name:        "nested logical condition (AND with OR)",
			logicalCond: nestedAnd,
			data:        data,
			want:        true,
			wantErr:     false,
		},
		{
			name: "empty sub-conditions",
			logicalCond: LogicalCondition{
				Op:   LogicalAnd,
				Cond: []any{},
			},
			data:    data,
			want:    false,
			wantErr: true,
		},
		{
			name: "unknown logical operator",
			logicalCond: LogicalCondition{
				Op:   "xor", // Unknown operator.
				Cond: []any{condAge25},
			},
			data:    data,
			want:    false,
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := CompileCondition(tt.logicalCond)(tt.data)
			if (err != nil) != tt.wantErr {
				t.Errorf("CompileCondition() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
			if got != tt.want {
				t.Errorf("CompileCondition() = %v, want %v", got, tt.want)
			}
		})
	}
}

// TestCompiledCondition_NestedMapNotFound tests error handling for missing intermediate map keys.
func TestCompiledCondition_NestedMapNotFound(t *testing.T) {
	nestedMap := variant.New(map[string]variant.Variant{
		"user": variant.New(map[string]variant.Variant{
			"profile": variant.New(map[string]variant.Variant{
				"name": variant.NewString("Alice"),
			}),
		}),
	})

	// Intermediate key doesn't exist in path
	cond := Condition{
		ColumnAttributeName: "user.settings.theme",
		Operator:            OpEqual,
		Value:               variant.NewString("dark"),
	}
	_, err := CompileCondition(cond)(nestedMap)
	if err == nil {
		t.Error("expected error when intermediate key 'settings' doesn't exist")
	}
}

func TestCompareValue_UInt64(t *testing.T) {
	v := variant.NewUInt64(100)
	r := variant.NewUInt64(50)

	ok, err := CompareValue(Condition{Operator: OpGreaterThan, Value: r}, v)
	if err != nil || !ok {
		t.Errorf("100 > 50 should be true, got ok=%v err=%v", ok, err)
	}

	ok, err = CompareValue(Condition{Operator: OpLessThan, Value: r}, v)
	if err != nil || ok {
		t.Errorf("100 < 50 should be false, got ok=%v err=%v", ok, err)
	}
}

func TestCompareValue_Bool(t *testing.T) {
	ok, err := CompareValue(Condition{Operator: OpEqual, Value: variant.NewBool(true)}, variant.NewBool(false))
	if err != nil {
		t.Fatal(err)
	}
	if ok {
		t.Error("true = false should be false")
	}
}

func TestCompiledLogicalCondition_OrWithError(t *testing.T) {
	data := variant.New(map[string]variant.Variant{"x": variant.NewInt(1)})
	invalidCond := Condition{ColumnAttributeName: "nonexistent", Operator: OpEqual, Value: variant.NewInt(0)}
	validCond := Condition{ColumnAttributeName: "x", Operator: OpEqual, Value: variant.NewInt(1)}

	// OR: first condition errors -> should return error immediately
	lc := LogicalCondition{
		Op:   LogicalOr,
		Cond: []any{invalidCond, validCond},
	}
	_, err := CompileCondition(lc)(data)
	if err == nil {
		t.Error("expected error when OR's first condition errors")
	}
}

func TestCompiledCondition_NonMapDataWithColumnName(t *testing.T) {
	// When data is not a map but column name is provided, MapGet on non-map returns false
	v := variant.NewInt(100)
	cond := Condition{
		ColumnAttributeName: "some_col",
		Operator:            OpEqual,
		Value:               variant.NewInt(100),
	}
	_, err := CompileCondition(cond)(v)
	if err == nil {
		t.Error("expected error when using column name with non-map data")
	}
}

func TestCompileConditionAnyType(t *testing.T) {
	data := variant.New(map[string]variant.Variant{
		"value": variant.NewInt(100),
	})
	validCond := Condition{ColumnAttributeName: "value", Operator: OpEqual, Value: variant.NewInt(100)}
	validLogicalCond := LogicalCondition{
		Op:   LogicalAnd,
		Cond: []any{validCond},
	}

	tests := []struct {
		name      string
		inputCond any
		data      variant.Variant
		want      bool
		wantErr   bool
	}{
		{
			name:      "condition is nil",
			inputCond: nil,
			data:      data,
			want:      true, // By design: nil conditions return true.
			wantErr:   false,
		},
		{
			name:      "condition is Condition type",
			inputCond: validCond,
			data:      data,
			want:      true,
			wantErr:   false,
		},
		{
			name:      "condition is LogicalCondition type",
			inputCond: validLogicalCond,
			data:      data,
			want:      true,
			wantErr:   false,
		},
		{
			name:      "condition is invalid type (int)",
			inputCond: 123, // Not a Condition or LogicalCondition type.
			data:      data,
			want:      false,
			wantErr:   true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := CompileCondition(tt.inputCond)(tt.data)
			if (err != nil) != tt.wantErr {
				t.Errorf("CompileCondition() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
			if got != tt.want {
				t.Errorf("CompileCondition() = %v, want %v", got, tt.want)
			}
		})
	}
}
