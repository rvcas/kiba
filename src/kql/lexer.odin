package kql

import "core:mem"

Token_Idx :: distinct u32

Token_Tag :: enum u8 {
	Eof = 0,
	Invalid,

	// Delimiters & pipe
	Pipe,      // |
	Arrow,     // ->
	LParen,    // (
	RParen,    // )
	LBracket,  // [
	RBracket,  // ]
	Comma,     // ,
	DotDot,    // ..
	At,        // @

	// Boolean & comparison operators
	And,       // && or 'and'
	Or,        // || or 'or'
	Bang,      // ! or 'not'
	Eq,        // ==
	Neq,       // !=
	Lt,        // <
	Lte,       // <=
	Gt,        // >
	Gte,       // >=
	TildeEq,        // ~= (substring match)
	EqTilde,        // =~ (regex match)
	BangTilde,      // !~ (regex not-match)

	// Literals & identifiers
	Ident,          // service, http.status, latency_ms, etc.
	Int,            // 250, -10
	Float,          // 73.5
	Duration,       // 15m, 1s, 6h, 7d, 500ms, 100us, 50ns
	String,         // "checkout"
	Hex_Id,         // 32-char trace_id or 16-char span_id hex literal

	// Keywords
	Kw_All,
	Kw_By,
	Kw_As,
	Kw_Top,
	Kw_Sort,
	Kw_Take,
	Kw_In,
	Kw_Exists,
	Kw_Starts_With,
	Kw_Ends_With,
	Kw_True,
	Kw_False,
	Kw_Null,
	Kw_Asc,
	Kw_Desc,
}

// Token is stored in #soa[dynamic]Token so tags, starts, and lengths live in separate contiguous arrays.
Token :: struct {
	tag:   Token_Tag,
	start: u32,
	len:   u32,
}

Token_List :: struct {
	source:    string,
	tokens:    #soa[dynamic]Token,
	allocator: mem.Allocator,
}

token_list_destroy :: proc(tl: ^Token_List) {
	delete(tl.tokens)
	tl^ = {}
}

token_text :: #force_inline proc(tl: ^Token_List, idx: Token_Idx) -> string {
	s := tl.tokens.start[idx]
	l := tl.tokens.len[idx]
	return tl.source[s : s+l]
}

@(private)
is_alpha :: #force_inline proc(c: u8) -> bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_'
}

@(private)
is_digit :: #force_inline proc(c: u8) -> bool {
	return c >= '0' && c <= '9'
}

@(private)
is_hex :: #force_inline proc(c: u8) -> bool {
	return is_digit(c) || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')
}

@(private)
is_ident_cont :: #force_inline proc(c: u8) -> bool {
	return is_alpha(c) || is_digit(c) || c == '.' || c == '-'
}

@(private)
classify_ident :: proc(word: string) -> Token_Tag {
	switch word {
	case "and":    return .And
	case "or":     return .Or
	case "not":    return .Bang
	case "all":    return .Kw_All
	case "by":     return .Kw_By
	case "as":     return .Kw_As
	case "top":    return .Kw_Top
	case "sort":   return .Kw_Sort
	case "take":   return .Kw_Take
	case "in":          return .Kw_In
	case "exists":      return .Kw_Exists
	case "starts_with": return .Kw_Starts_With
	case "ends_with":   return .Kw_Ends_With
	case "true":        return .Kw_True
	case "false":  return .Kw_False
	case "null":   return .Kw_Null
	case "asc":    return .Kw_Asc
	case "desc":   return .Kw_Desc
	}
	return .Ident
}

// lex tokenizes a Kiba Query DSL string into a contiguous #soa[dynamic]Token stream in a single linear pass.
lex :: proc(source: string, allocator := context.allocator) -> Token_List {
	tl := Token_List {
		source    = source,
		tokens    = make(#soa[dynamic]Token, 0, max(32, len(source)/4), allocator),
		allocator = allocator,
	}

	n := len(source)
	i := 0
	for i < n {
		c := source[i]

		// Skip whitespace.
		if c == ' ' || c == '\t' || c == '\n' || c == '\r' {
			i += 1
			continue
		}

		// Skip # line comments.
		if c == '#' {
			for i < n && source[i] != '\n' {
				i += 1
			}
			continue
		}

		start := u32(i)

		switch c {
		case '@':
			append_soa(&tl.tokens, Token{tag = .At, start = start, len = 1})
			i += 1
		case '(':
			append_soa(&tl.tokens, Token{tag = .LParen, start = start, len = 1})
			i += 1
		case ')':
			append_soa(&tl.tokens, Token{tag = .RParen, start = start, len = 1})
			i += 1
		case '[':
			append_soa(&tl.tokens, Token{tag = .LBracket, start = start, len = 1})
			i += 1
		case ']':
			append_soa(&tl.tokens, Token{tag = .RBracket, start = start, len = 1})
			i += 1
		case ',':
			append_soa(&tl.tokens, Token{tag = .Comma, start = start, len = 1})
			i += 1
		case '|':
			if i + 1 < n && source[i+1] == '|' {
				append_soa(&tl.tokens, Token{tag = .Or, start = start, len = 2})
				i += 2
			} else {
				append_soa(&tl.tokens, Token{tag = .Pipe, start = start, len = 1})
				i += 1
			}
		case '&':
			if i + 1 < n && source[i+1] == '&' {
				append_soa(&tl.tokens, Token{tag = .And, start = start, len = 2})
				i += 2
			} else {
				// Allow single '&' as boolean AND as well.
				append_soa(&tl.tokens, Token{tag = .And, start = start, len = 1})
				i += 1
			}
		case '!':
			if i + 1 < n && source[i+1] == '=' {
				append_soa(&tl.tokens, Token{tag = .Neq, start = start, len = 2})
				i += 2
			} else if i + 1 < n && source[i+1] == '~' {
				append_soa(&tl.tokens, Token{tag = .BangTilde, start = start, len = 2})
				i += 2
			} else {
				append_soa(&tl.tokens, Token{tag = .Bang, start = start, len = 1})
				i += 1
			}
		case '=':
			if i + 1 < n && source[i+1] == '=' {
				append_soa(&tl.tokens, Token{tag = .Eq, start = start, len = 2})
				i += 2
			} else if i + 1 < n && source[i+1] == '~' {
				append_soa(&tl.tokens, Token{tag = .EqTilde, start = start, len = 2})
				i += 2
			} else {
				append_soa(&tl.tokens, Token{tag = .Invalid, start = start, len = 1})
				i += 1
			}
		case '~':
			if i + 1 < n && source[i+1] == '=' {
				append_soa(&tl.tokens, Token{tag = .TildeEq, start = start, len = 2})
				i += 2
			} else {
				append_soa(&tl.tokens, Token{tag = .Invalid, start = start, len = 1})
				i += 1
			}
		case '<':
			if i + 1 < n && source[i+1] == '=' {
				append_soa(&tl.tokens, Token{tag = .Lte, start = start, len = 2})
				i += 2
			} else {
				append_soa(&tl.tokens, Token{tag = .Lt, start = start, len = 1})
				i += 1
			}
		case '>':
			if i + 1 < n && source[i+1] == '=' {
				append_soa(&tl.tokens, Token{tag = .Gte, start = start, len = 2})
				i += 2
			} else {
				append_soa(&tl.tokens, Token{tag = .Gt, start = start, len = 1})
				i += 1
			}
		case '.':
			if i + 1 < n && source[i+1] == '.' {
				append_soa(&tl.tokens, Token{tag = .DotDot, start = start, len = 2})
				i += 2
			} else {
				append_soa(&tl.tokens, Token{tag = .Invalid, start = start, len = 1})
				i += 1
			}
		case '-':
			if i + 1 < n && source[i+1] == '>' {
				append_soa(&tl.tokens, Token{tag = .Arrow, start = start, len = 2})
				i += 2
			} else if i + 1 < n && is_digit(source[i+1]) {
				// Negative integer, float, or negative relative duration (-2h).
				i += 1
				tag, end := scan_number_or_duration(source, i)
				append_soa(&tl.tokens, Token{tag = tag, start = start, len = u32(end) - start})
				i = end
			} else {
				append_soa(&tl.tokens, Token{tag = .Invalid, start = start, len = 1})
				i += 1
			}
		case '"', '\'':
			quote := c
			i += 1
			for i < n && source[i] != quote {
				if source[i] == '\\' && i + 1 < n {
					i += 2
					continue
				}
				i += 1
			}
			if i < n && source[i] == quote {
				i += 1
				append_soa(&tl.tokens, Token{tag = .String, start = start, len = u32(i) - start})
			} else {
				append_soa(&tl.tokens, Token{tag = .Invalid, start = start, len = u32(i) - start})
			}
		case:
			if is_digit(c) {
				// Check for 16-char or 32-char bare hex trace/span IDs (or 0x prefixed).
				if c == '0' && i + 1 < n && (source[i+1] == 'x' || source[i+1] == 'X') {
					j := i + 2
					for j < n && is_hex(source[j]) {
						j += 1
					}
					append_soa(&tl.tokens, Token{tag = .Hex_Id, start = start, len = u32(j) - start})
					i = j
				} else {
					// Peek if this is a 16-char or 32-char pure hex literal (e.g., trace == 010203...0f10).
					h_end := i
					has_hex_letter := false
					for h_end < n && is_hex(source[h_end]) {
						if !is_digit(source[h_end]) {
							has_hex_letter = true
						}
						h_end += 1
					}
					hlen := h_end - i
					if (hlen == 32 || hlen == 16) && has_hex_letter && (h_end == n || !is_alpha(source[h_end])) {
						append_soa(&tl.tokens, Token{tag = .Hex_Id, start = start, len = u32(hlen)})
						i = h_end
					} else {
						tag, end := scan_number_or_duration(source, i)
						append_soa(&tl.tokens, Token{tag = tag, start = start, len = u32(end) - start})
						i = end
					}
				}
			} else if is_alpha(c) {
				// Also detect 16/32-char lowercase hex IDs starting with a-f (only if pure hex & exact length 16 or 32).
				j := i
				all_hex := true
				for j < n && (is_ident_cont(source[j])) {
					if source[j] == '.' && j + 1 < n && source[j+1] == '.' {
						break
					}
					if !is_hex(source[j]) {
						all_hex = false
					}
					j += 1
				}
				word := source[i:j]
				if all_hex && (len(word) == 32 || len(word) == 16) {
					append_soa(&tl.tokens, Token{tag = .Hex_Id, start = start, len = u32(len(word))})
				} else {
					append_soa(&tl.tokens, Token{tag = classify_ident(word), start = start, len = u32(len(word))})
				}
				i = j
			} else {
				append_soa(&tl.tokens, Token{tag = .Invalid, start = start, len = 1})
				i += 1
			}
		}
	}

	append_soa(&tl.tokens, Token{tag = .Eof, start = u32(n), len = 0})
	return tl
}

@(private)
scan_number_or_duration :: proc(source: string, start_idx: int) -> (tag: Token_Tag, end: int) {
	n := len(source)
	i := start_idx
	for i < n && is_digit(source[i]) {
		i += 1
	}

	// Float literal (careful not to consume '..' range operator!).
	if i < n && source[i] == '.' && (i + 1 >= n || source[i+1] != '.') && (i + 1 < n && is_digit(source[i+1])) {
		i += 1
		for i < n && is_digit(source[i]) {
			i += 1
		}
		return .Float, i
	}

	// Duration suffix: ns, us, ms, s, m, h, d.
	if i < n && is_alpha(source[i]) {
		u_start := i
		for i < n && is_alpha(source[i]) {
			i += 1
		}
		unit := source[u_start:i]
		switch unit {
		case "ns", "us", "ms", "s", "m", "h", "d":
			return .Duration, i
		}
		return .Invalid, i
	}

	return .Int, i
}
