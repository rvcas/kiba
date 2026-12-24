package kql

MAX_EXPR_DEPTH :: 64

@(private)
Parser :: struct {
	ast:        ^Ast,
	cur:        u32,
	expr_depth: int,
}

@(private)
p_tag :: #force_inline proc(p: ^Parser) -> Token_Tag {
	return p.ast.tokens.tokens.tag[p.cur]
}

@(private)
p_peek_tag :: #force_inline proc(p: ^Parser, ahead: u32) -> Token_Tag {
	idx := p.cur + ahead
	if int(idx) >= len(p.ast.tokens.tokens) {
		return .Eof
	}
	return p.ast.tokens.tokens.tag[idx]
}

@(private)
p_advance :: #force_inline proc(p: ^Parser) -> Token_Idx {
	idx := Token_Idx(p.cur)
	if p_tag(p) != .Eof {
		p.cur += 1
	}
	return idx
}

@(private)
p_error :: proc(p: ^Parser, msg: string) {
	if !p.ast.has_error {
		p.ast.has_error = true
		p.ast.err_msg = msg
		p.ast.err_pos = p.ast.tokens.tokens.start[p.cur]
	}
}

@(private)
p_expect :: proc(p: ^Parser, expected: Token_Tag, msg: string) -> (tok: Token_Idx, ok: bool) {
	if p_tag(p) != expected {
		p_error(p, msg)
		return 0, false
	}
	return p_advance(p), true
}

// parse parses a Kiba Query DSL string into a flat, zero-pointer #soa Ast.
parse :: proc(source: string, allocator := context.allocator) -> Ast {
	a := Ast {
		tokens     = lex(source, allocator),
		nodes      = make(#soa[dynamic]Ast_Node, 1, 64, allocator), // index 0 = NODE_NONE
		extra_data = make([dynamic]u32, 0, 64, allocator),
		allocator  = allocator,
	}
	a.nodes.tag[0] = .Invalid

	p := Parser{ast = &a, cur = 0}
	a.root = parse_query(&p)
	return a
}

@(private)
parse_query :: proc(p: ^Parser) -> Node_Idx {
	win := NODE_NONE
	if p_tag(p) == .At {
		win = parse_window(p)
		if p.ast.has_error {
			return NODE_NONE
		}
	}

	stages := make([dynamic]u32, 0, 8, p.ast.allocator)
	defer delete(stages)

	// Allow optional leading '|' after window, or direct first stage when no window is given.
	for !p.ast.has_error && p_tag(p) != .Eof {
		if p_tag(p) == .Pipe {
			_ = p_advance(p)
		} else if len(stages) > 0 || win != NODE_NONE {
			p_error(p, "expected '|' before next pipeline stage")
			return NODE_NONE
		}
		if p_tag(p) == .Eof {
			p_error(p, "trailing '|' with no stage")
			return NODE_NONE
		}
		st := parse_stage(p)
		if p.ast.has_error {
			return NODE_NONE
		}
		append(&stages, u32(st))
	}

	if win == NODE_NONE && len(stages) == 0 {
		p_error(p, "empty query")
		return NODE_NONE
	}

	extra := ast_add_extra_slice(p.ast, stages[:])
	return ast_add_node(p.ast, .Query, u32(win), extra)
}

@(private)
parse_window :: proc(p: ^Parser) -> Node_Idx {
	_, _ = p_expect(p, .At, "expected '@'")

	#partial switch p_tag(p) {
	case .Kw_All:
		_ = p_advance(p)
		return ast_add_node(p.ast, .Window_All)
	case .Duration, .Int:
		first := p_advance(p)
		if p_tag(p) == .DotDot {
			_ = p_advance(p)
			if p_tag(p) != .Duration && p_tag(p) != .Int {
				p_error(p, "expected end duration or timestamp after '..'")
				return NODE_NONE
			}
			second := p_advance(p)
			return ast_add_node(p.ast, .Window_Range, u32(first), u32(second))
		}
		if p.ast.tokens.tokens.tag[first] != .Duration {
			p_error(p, "expected duration (e.g. @15m) or range (@start..end)")
			return NODE_NONE
		}
		return ast_add_node(p.ast, .Window_Rel, u32(first), 0)
	case .LBracket:
		_ = p_advance(p)
		if p_tag(p) != .Duration && p_tag(p) != .Int {
			p_error(p, "expected range start inside @[...]")
			return NODE_NONE
		}
		first := p_advance(p)
		if _, ok := p_expect(p, .DotDot, "expected '..' in time range"); !ok {
			return NODE_NONE
		}
		if p_tag(p) != .Duration && p_tag(p) != .Int {
			p_error(p, "expected range end after '..'")
			return NODE_NONE
		}
		second := p_advance(p)
		if _, ok := p_expect(p, .RBracket, "expected ']' closing time range"); !ok {
			return NODE_NONE
		}
		return ast_add_node(p.ast, .Window_Range, u32(first), u32(second))
	case:
		p_error(p, "expected time window after '@' (e.g. @15m, @-2h..-1h, or @all)")
		return NODE_NONE
	}
}

@(private)
parse_stage :: proc(p: ^Parser) -> Node_Idx {
	#partial switch p_tag(p) {
	case .Kw_By:
		return parse_group_stage(p)
	case .Arrow:
		// Ungrouped aggregation stage: | -> count(), p99(latency_ms)
		_ = p_advance(p)
		empty_groups := ast_add_extra_slice(p.ast, nil)
		aggs := parse_agg_list(p)
		if p.ast.has_error {
			return NODE_NONE
		}
		return ast_add_node(p.ast, .Stage_Group, empty_groups, aggs)
	case .Kw_Top:
		return parse_top_stage(p)
	case .Kw_Sort:
		return parse_sort_stage(p)
	case .Kw_Take:
		return parse_take_stage(p)
	case:
		expr := parse_or_expr(p)
		if p.ast.has_error {
			return NODE_NONE
		}
		return ast_add_node(p.ast, .Stage_Filter, u32(expr), 0)
	}
}

@(private)
parse_group_stage :: proc(p: ^Parser) -> Node_Idx {
	_ = p_advance(p) // consume 'by'
	if _, ok := p_expect(p, .LParen, "expected '(' after 'by'"); !ok {
		return NODE_NONE
	}

	groups := make([dynamic]u32, 0, 4, p.ast.allocator)
	defer delete(groups)

	if p_tag(p) != .RParen {
		for {
			if p_tag(p) == .Duration {
				dtok := p_advance(p)
				append(&groups, u32(ast_add_node(p.ast, .Group_Bucket, u32(dtok), 0)))
			} else if p_tag(p) == .Ident {
				ftok := p_advance(p)
				append(&groups, u32(ast_add_node(p.ast, .Group_Field, u32(ftok), 0)))
			} else {
				p_error(p, "expected field name or duration bucket inside by(...)")
				return NODE_NONE
			}
			if p_tag(p) == .Comma {
				_ = p_advance(p)
				continue
			}
			break
		}
	}

	if _, ok := p_expect(p, .RParen, "expected ')' after by(...) keys"); !ok {
		return NODE_NONE
	}

	grp_extra := ast_add_extra_slice(p.ast, groups[:])
	agg_extra: u32
	if p_tag(p) == .Arrow {
		_ = p_advance(p)
		agg_extra = parse_agg_list(p)
		if p.ast.has_error {
			return NODE_NONE
		}
	} else {
		// Default aggregation when '-> ...' is omitted: count().
		agg_extra = ast_add_extra_slice(p.ast, nil)
	}

	return ast_add_node(p.ast, .Stage_Group, grp_extra, agg_extra)
}

@(private)
parse_agg_list :: proc(p: ^Parser) -> u32 {
	aggs := make([dynamic]u32, 0, 4, p.ast.allocator)
	defer delete(aggs)

	for {
		fn_tok, ok := p_expect(p, .Ident, "expected aggregation function (e.g. count, sum, avg, min, max, p99, rate)")
		if !ok {
			return 0
		}
		if _, pok := p_expect(p, .LParen, "expected '(' after aggregation function"); !pok {
			return 0
		}

		arg_node := NODE_NONE
		if p_tag(p) != .RParen {
			// rate(...) accepts a boolean predicate; other aggs accept an attribute identifier.
			fn_name := token_text(&p.ast.tokens, fn_tok)
			if fn_name == "rate" {
				arg_node = parse_or_expr(p)
			} else {
				arg_tok, aok := p_expect(p, .Ident, "expected column name inside aggregation")
				if !aok {
					return 0
				}
				arg_node = ast_add_node(p.ast, .Val_Ident, u32(arg_tok), 0)
			}
			if p.ast.has_error {
				return 0
			}
		}

		if _, rpok := p_expect(p, .RParen, "expected ')' closing aggregation"); !rpok {
			return 0
		}

		alias_tok := Token_Idx(0)
		if p_tag(p) == .Kw_As {
			_ = p_advance(p)
			at, aok := p_expect(p, .Ident, "expected alias identifier after 'as'")
			if !aok {
				return 0
			}
			alias_tok = at
		}

		item_extra := ast_add_extra3(p.ast, u32(fn_tok), u32(arg_node), u32(alias_tok))
		append(&aggs, u32(ast_add_node(p.ast, .Agg_Item, item_extra, 0)))

		if p_tag(p) == .Comma {
			_ = p_advance(p)
			continue
		}
		break
	}

	return ast_add_extra_slice(p.ast, aggs[:])
}

@(private)
parse_top_stage :: proc(p: ^Parser) -> Node_Idx {
	_ = p_advance(p) // consume 'top'
	if _, ok := p_expect(p, .LParen, "expected '(' after 'top'"); !ok {
		return NODE_NONE
	}
	lim_tok, lok := p_expect(p, .Int, "expected integer limit in top(N[, col])")
	if !lok {
		return NODE_NONE
	}
	col_tok := Token_Idx(0)
	if p_tag(p) == .Comma {
		_ = p_advance(p)
		ct, cok := p_expect(p, .Ident, "expected sort column/alias after ',' in top(...)")
		if !cok {
			return NODE_NONE
		}
		col_tok = ct
	}
	if _, rok := p_expect(p, .RParen, "expected ')' closing top(...)"); !rok {
		return NODE_NONE
	}
	return ast_add_node(p.ast, .Stage_Top, u32(lim_tok), u32(col_tok))
}

@(private)
parse_sort_stage :: proc(p: ^Parser) -> Node_Idx {
	_ = p_advance(p) // consume 'sort'
	if _, ok := p_expect(p, .LParen, "expected '(' after 'sort'"); !ok {
		return NODE_NONE
	}
	col_tok, cok := p_expect(p, .Ident, "expected column name in sort(col[, asc|desc])")
	if !cok {
		return NODE_NONE
	}
	is_desc: u32 = 0
	if p_tag(p) == .Comma {
		_ = p_advance(p)
		if p_tag(p) == .Kw_Desc {
			_ = p_advance(p)
			is_desc = 1
		} else if p_tag(p) == .Kw_Asc {
			_ = p_advance(p)
			is_desc = 0
		} else {
			p_error(p, "expected 'asc' or 'desc' in sort(...)")
			return NODE_NONE
		}
	}
	if _, rok := p_expect(p, .RParen, "expected ')' closing sort(...)"); !rok {
		return NODE_NONE
	}
	return ast_add_node(p.ast, .Stage_Sort, u32(col_tok), is_desc)
}

@(private)
parse_take_stage :: proc(p: ^Parser) -> Node_Idx {
	_ = p_advance(p) // consume 'take'
	if _, ok := p_expect(p, .LParen, "expected '(' after 'take'"); !ok {
		return NODE_NONE
	}
	lim_tok, lok := p_expect(p, .Int, "expected integer limit in take(N)")
	if !lok {
		return NODE_NONE
	}
	if _, rok := p_expect(p, .RParen, "expected ')' closing take(...)"); !rok {
		return NODE_NONE
	}
	return ast_add_node(p.ast, .Stage_Take, u32(lim_tok), 0)
}

@(private)
parse_or_expr :: proc(p: ^Parser) -> Node_Idx {
	left := parse_and_expr(p)
	for !p.ast.has_error && p_tag(p) == .Or {
		_ = p_advance(p)
		right := parse_and_expr(p)
		left = ast_add_node(p.ast, .Expr_Or, u32(left), u32(right))
	}
	return left
}

@(private)
parse_and_expr :: proc(p: ^Parser) -> Node_Idx {
	left := parse_unary_expr(p)
	for !p.ast.has_error && p_tag(p) == .And {
		_ = p_advance(p)
		right := parse_unary_expr(p)
		left = ast_add_node(p.ast, .Expr_And, u32(left), u32(right))
	}
	return left
}

@(private)
parse_unary_expr :: proc(p: ^Parser) -> Node_Idx {
	if p.expr_depth >= MAX_EXPR_DEPTH {
		p_error(p, "expression nesting depth exceeds limit")
		return NODE_NONE
	}
	p.expr_depth += 1
	defer p.expr_depth -= 1

	if p_tag(p) == .Bang {
		_ = p_advance(p)
		inner := parse_unary_expr(p)
		return ast_add_node(p.ast, .Expr_Not, u32(inner), 0)
	}
	if p_tag(p) == .LParen {
		_ = p_advance(p)
		inner := parse_or_expr(p)
		if _, ok := p_expect(p, .RParen, "expected ')' closing grouped expression"); !ok {
			return NODE_NONE
		}
		return inner
	}
	if p_tag(p) == .Kw_Exists {
		_ = p_advance(p)
		if _, ok := p_expect(p, .LParen, "expected '(' after 'exists'"); !ok {
			return NODE_NONE
		}
		ftok, fok := p_expect(p, .Ident, "expected attribute name inside exists(...)")
		if !fok {
			return NODE_NONE
		}
		if _, rok := p_expect(p, .RParen, "expected ')' closing exists(...)"); !rok {
			return NODE_NONE
		}
		return ast_add_node(p.ast, .Expr_Exists, u32(ftok), 0)
	}
	return parse_comparison(p)
}

@(private)
parse_comparison :: proc(p: ^Parser) -> Node_Idx {
	ftok, fok := p_expect(p, .Ident, "expected field name in filter expression")
	if !fok {
		return NODE_NONE
	}

	if p_tag(p) == .Kw_In {
		_ = p_advance(p)
		if _, ok := p_expect(p, .LBracket, "expected '[' after 'in'"); !ok {
			return NODE_NONE
		}
		vals := make([dynamic]u32, 0, 8, p.ast.allocator)
		defer delete(vals)
		if p_tag(p) != .RBracket {
			for {
				v := parse_value(p)
				if p.ast.has_error {
					return NODE_NONE
				}
				append(&vals, u32(v))
				if p_tag(p) == .Comma {
					_ = p_advance(p)
					continue
				}
				break
			}
		}
		if _, rok := p_expect(p, .RBracket, "expected ']' closing 'in [...]' list"); !rok {
			return NODE_NONE
		}
		extra := ast_add_extra_slice(p.ast, vals[:])
		return ast_add_node(p.ast, .Expr_In, u32(ftok), extra)
	}

	op_tag := p_tag(p)
	#partial switch op_tag {
	case .Eq, .Neq, .Lt, .Lte, .Gt, .Gte, .TildeEq, .EqTilde, .BangTilde, .Kw_Starts_With, .Kw_Ends_With:
		op_tok := p_advance(p)
		rhs := parse_value(p)
		if p.ast.has_error {
			return NODE_NONE
		}
		extra := ast_add_extra3(p.ast, u32(ftok), u32(op_tok), u32(rhs))
		return ast_add_node(p.ast, .Expr_Cmp, extra, 0)
	case:
		p_error(p, "expected comparison operator (==, !=, <, <=, >, >=, ~=, =~, !~, starts_with, ends_with, or in)")
		return NODE_NONE
	}
}

@(private)
parse_value :: proc(p: ^Parser) -> Node_Idx {
	#partial switch p_tag(p) {
	case .String:   return ast_add_node(p.ast, .Val_String, u32(p_advance(p)), 0)
	case .Int:      return ast_add_node(p.ast, .Val_Int, u32(p_advance(p)), 0)
	case .Float:    return ast_add_node(p.ast, .Val_Float, u32(p_advance(p)), 0)
	case .Hex_Id:   return ast_add_node(p.ast, .Val_Hex, u32(p_advance(p)), 0)
	case .Duration: return ast_add_node(p.ast, .Val_Duration, u32(p_advance(p)), 0)
	case .Kw_True, .Kw_False:
		return ast_add_node(p.ast, .Val_Bool, u32(p_advance(p)), 0)
	case .Kw_Null:  return ast_add_node(p.ast, .Val_Null, u32(p_advance(p)), 0)
	case .Ident:    return ast_add_node(p.ast, .Val_Ident, u32(p_advance(p)), 0)
	case:
		p_error(p, "expected literal value (string, int, float, bool, hex ID, or enum ident)")
		return NODE_NONE
	}
}
