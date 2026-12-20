package qvp

import "github.com/mababaNiubi/qv-lite/tsdbv2/internal/columncodec"

// Dynamic 与 Structure 是引擎层的复合列布局标记，不会作为标量类型直接传给叶子列编码器。
const (
	Dynamic   columncodec.Kind = 0x80
	Structure columncodec.Kind = 0x81
	// MaxStructureBytes 限制单个规范化结构（含字段 ID、状态、长度与载荷）的最大字节数；
	// 同帧还需容纳时间戳、行组索引和校验和。
	MaxStructureBytes = 2 * FrameTarget
)

func VariablePayload(k columncodec.Kind) bool {
	return k == columncodec.String || k == Dynamic || k == Structure
}

func PayloadLimit(k columncodec.Kind) int {
	switch k {
	case Dynamic:
		// 最大标量文本加上 1B 类型标记和最多 10B uvarint 长度。
		return MaxTextBytes + 1 + 10
	case Structure:
		return MaxStructureBytes
	default:
		return MaxTextBytes
	}
}

// MaxStructureDepth 保持载荷与登记表 JSON 共用的嵌套深度上限。
const MaxStructureDepth = (10000 - 1) / 2
