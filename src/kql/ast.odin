package kql

import "core:mem"

Node_Idx :: distinct u32
NODE_NONE :: Node_Idx(0)

// Node_Tag identifies every AST node kind in a compact 1-byte tag.
Node_Tag :: enum u8 {
	Invalid = 0,

	// Top-level query node:
	//   lhs = window Node_Idx (or NODE_NONE)
	//   rhs = extra_data index -> [stage_count, stage_0, stage_1, ...]
	Query,

	// Time windows:
	Window_All,      // @all
	Window_Rel,      // @15m           | lhs = duration Token_Idx
	Window_Range,    // @-2h..-1h      | lhs = start Token_Idx, rhs = end Token_Idx

	// Pipeline stages:
	Stage_Filter,    // | <expr>       | lhs = expr Node_Idx
	Stage_Group,     // | by(...) -> aggs | lhs = extra_idx [group_count, g0..], rhs = extra_idx [agg_count, a0..]
	Stage_Top,       // | top(N, col)  | lhs = limit Token_Idx, rhs = col Token_Idx (or 0)
	Stage_Sort,      // | sort(col, dir) | lhs = col Token_Idx, rhs = 1 (desc) or 0 (asc)
	Stage_Take,      // | take(N)      | lhs = limit Token_Idx

	// Group items:
	Group_Field,     // lhs = ident Token_Idx
	Group_Bucket,    // lhs = duration Token_Idx

	// Agg items:
	//   lhs = extra_idx -> [fn_tok, arg_node_or_0, alias_tok_or_0]
	Agg_Item,

	// Predicate expressions:
	Expr_And,        // lhs = left Node_Idx, rhs = right Node_Idx
	Expr_Or,         // lhs = left Node_Idx, rhs = right Node_Idx
	Expr_Not,        // lhs = inner Node_Idx
	Expr_Cmp,        // lhs = extra_idx -> [field_tok, op_tok, rhs_node]
	Expr_Exists,     // lhs = field Token_Idx
	Expr_In,         // lhs = field Token_Idx, rhs = extra_idx -> [val_count, val_node_0, ...]

	// Value / literal expressions:
	Val_Ident,       // lhs = Token_Idx (e.g., kind == span, sev >= warn)
	Val_Int,         // lhs = Token_Idx
	Val_Float,       // lhs = Token_Idx
	Val_String,      // lhs = Token_Idx
	Val_Bool,        // lhs = Token_Idx
	Val_Null,        // lhs = Token_Idx
	Val_Hex,         // lhs = Token_Idx
	Val_Duration,    // lhs = Token_Idx
}

// Ast_Node is a compact 12-byte Zig-compiler-style flat node stored in #soa[dynamic]Ast_Node.
// Zero heap pointers, zero pointer chasing, and O(1) bulk deallocation.
Ast_Node :: struct {
	tag: Node_Tag,
	lhs: u32,
	rhs: u32,
}

// Ast owns the #soa token stream, #soa node array, and flat extra_data u32 pool.
// Index 0 is always reserved as NODE_NONE (Invalid).
Ast :: struct {
	tokens:     Token_List,
	nodes:      #soa[dynamic]Ast_Node,
	extra_data: [dynamic]u32,
	root:       Node_Idx,
	has_error:  bool,
	err_msg:    string,
	err_pos:    u32,
	allocator:  mem.Allocator,
}

ast_destroy :: proc(a: ^Ast) {
	token_list_destroy(&a.tokens)
	delete(a.nodes)
	delete(a.extra_data)
	a^ = {}
}

ast_add_node :: #force_inline proc(a: ^Ast, tag: Node_Tag, lhs: u32 = 0, rhs: u32 = 0) -> Node_Idx {
	idx := Node_Idx(len(a.nodes))
	append_soa(&a.nodes, Ast_Node{tag = tag, lhs = lhs, rhs = rhs})
	return idx
}

ast_add_extra_slice :: proc(a: ^Ast, items: []u32) -> u32 {
	start := u32(len(a.extra_data))
	append(&a.extra_data, u32(len(items)))
	if len(items) > 0 {
		append(&a.extra_data, ..items)
	}
	return start
}

ast_extra_slice :: #force_inline proc(a: ^Ast, extra_idx: u32) -> []u32 {
	count := a.extra_data[extra_idx]
	start := extra_idx + 1
	return a.extra_data[start : start+count]
}

ast_add_extra3 :: #force_inline proc(a: ^Ast, v0, v1, v2: u32) -> u32 {
	start := u32(len(a.extra_data))
	append(&a.extra_data, v0, v1, v2)
	return start
}
