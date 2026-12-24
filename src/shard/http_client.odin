package shard

import "core:fmt"
import "core:net"
import "core:strconv"
import "core:strings"
import "core:time"

Parsed_URL :: struct {
	host:     string,
	port:     int,
	base_uri: string,
}

// parse_http_url parses "http://host[:port][/path]" (plain HTTP/1.1 only; use kiba-gateway's
// coldstore S3 bridge for HTTPS/SigV4 object stores like AWS S3, GCS, or R2).
parse_http_url :: proc(url: string) -> (u: Parsed_URL, ok: bool) {
	if !strings.has_prefix(url, "http://") {
		return {}, false
	}
	rest := url[len("http://"):]
	slash := strings.index_byte(rest, '/')
	hostport := rest
	if slash >= 0 {
		hostport = rest[:slash]
		u.base_uri = strings.trim_right(rest[slash:], "/")
	}
	if len(hostport) == 0 {
		return {}, false
	}

	u.port = 80
	colon := strings.last_index_byte(hostport, ':')
	if colon > 0 && !strings.contains(hostport[colon:], "]") {
		u.host = hostport[:colon]
		p, pok := strconv.parse_int(hostport[colon+1:])
		if !pok || p <= 0 || p > 65535 {
			return {}, false
		}
		u.port = p
	} else {
		u.host = hostport
	}
	u.host = strings.trim_prefix(strings.trim_suffix(u.host, "]"), "[")
	return u, len(u.host) > 0
}

@(private)
dial_url :: proc(u: Parsed_URL) -> (sock: net.TCP_Socket, ok: bool) {
	addr_str := fmt.tprintf("%s:%d", u.host, u.port)
	s, err := net.dial_tcp(addr_str)
	if err != nil {
		return {}, false
	}
	_ = net.set_option(s, .Receive_Timeout, 30 * time.Second)
	_ = net.set_option(s, .Send_Timeout, 30 * time.Second)
	return s, true
}

@(private)
send_all_tcp :: proc(s: net.TCP_Socket, data: []u8) -> bool {
	sent := 0
	for sent < len(data) {
		n, err := net.send_tcp(s, data[sent:])
		if err != nil || n <= 0 {
			return false
		}
		sent += n
	}
	return true
}

@(private)
decode_chunked_body :: proc(raw: []u8, out: ^[dynamic]u8) -> bool {
	pos := 0
	for pos < len(raw) {
		nl := strings.index(string(raw[pos:]), "\r\n")
		if nl < 0 {
			return false
		}
		size_str := strings.trim_space(string(raw[pos : pos+nl]))
		if semi := strings.index_byte(size_str, ';'); semi >= 0 {
			size_str = strings.trim_space(size_str[:semi])
		}
		chunk_len, ok := strconv.parse_u64_of_base(size_str, 16)
		if !ok {
			return false
		}
		pos += nl + 2
		if chunk_len == 0 {
			return true
		}
		if pos + int(chunk_len) > len(raw) {
			return false
		}
		append(out, ..raw[pos : pos+int(chunk_len)])
		pos += int(chunk_len)
		if pos + 2 <= len(raw) && raw[pos] == '\r' && raw[pos+1] == '\n' {
			pos += 2
		}
	}
	return true
}

@(private)
http_do :: proc(
	base_url: string,
	method: string,
	object_key: string,
	range_hdr: string,
	body: []u8,
	want_body: bool,
	allocator := context.allocator,
) -> (
	status_code: int,
	resp_body: [dynamic]u8,
	content_length: i64,
	ok: bool,
) {
	u, uok := parse_http_url(base_url)
	if !uok {
		return 0, nil, -1, false
	}
	sock, dok := dial_url(u)
	if !dok {
		return 0, nil, -1, false
	}
	defer net.close(sock)

	key := strings.trim_left(object_key, "/")
	path := fmt.tprintf("%s/%s", u.base_uri, key)
	if !strings.has_prefix(path, "/") {
		path = fmt.tprintf("/%s", path)
	}

	hb := strings.builder_make(0, 256, allocator)
	defer strings.builder_destroy(&hb)
	fmt.sbprintf(&hb, "%s %s HTTP/1.1\r\nHost: %s:%d\r\nConnection: close\r\n", method, path, u.host, u.port)
	if len(range_hdr) > 0 {
		fmt.sbprintf(&hb, "Range: %s\r\n", range_hdr)
	}
	if len(body) > 0 || method == "PUT" {
		fmt.sbprintf(&hb, "Content-Length: %d\r\n", len(body))
	}
	strings.write_string(&hb, "\r\n")

	if !send_all_tcp(sock, transmute([]u8)strings.to_string(hb)) {
		return 0, nil, -1, false
	}
	if len(body) > 0 && !send_all_tcp(sock, body) {
		return 0, nil, -1, false
	}

	raw := make([dynamic]u8, 0, 4096, allocator)
	defer delete(raw)
	tmp: [16384]u8
	hdr_end := -1
	content_length = -1
	is_chunked := false

	for {
		n, err := net.recv_tcp(sock, tmp[:])
		if n > 0 {
			append(&raw, ..tmp[:n])
			if hdr_end < 0 {
				if idx := strings.index(string(raw[:]), "\r\n\r\n"); idx >= 0 {
					hdr_end = idx + 4
					hdr_text := string(raw[:idx])
					lines := strings.split_lines(hdr_text, allocator)
					if len(lines) > 0 {
						parts := strings.fields(lines[0], allocator)
						if len(parts) >= 2 {
							if sc, scok := strconv.parse_int(parts[1]); scok {
								status_code = sc
							}
						}
						delete(parts)
					}
					for line in lines[1:] {
						lower := strings.to_lower(line, allocator)
						if strings.has_prefix(lower, "content-length:") {
							v := strings.trim_space(line[len("content-length:"):])
							if cl, clok := strconv.parse_i64(v); clok {
								content_length = cl
							}
						} else if strings.has_prefix(lower, "transfer-encoding:") && strings.contains(lower, "chunked") {
							is_chunked = true
						}
						delete(lower)
					}
					delete(lines)
					if !want_body {
						break
					}
				}
			}
			if hdr_end >= 0 && content_length >= 0 && len(raw)-hdr_end >= int(content_length) {
				break
			}
		}
		if err != nil || n == 0 {
			break
		}
	}

	if hdr_end < 0 || status_code == 0 {
		return 0, nil, -1, false
	}

	if want_body {
		resp_body = make([dynamic]u8, 0, max(0, len(raw)-hdr_end), allocator)
		body_slice := raw[hdr_end:]
		if is_chunked {
			if !decode_chunked_body(body_slice, &resp_body) {
				delete(resp_body)
				return status_code, nil, content_length, false
			}
		} else {
			if content_length >= 0 && int(content_length) < len(body_slice) {
				body_slice = body_slice[:int(content_length)]
			}
			append(&resp_body, ..body_slice)
		}
	}
	return status_code, resp_body, content_length, true
}

http_put :: proc(base_url, object_key: string, data: []u8, allocator := context.allocator) -> bool {
	code, body, _, ok := http_do(base_url, "PUT", object_key, "", data, false, allocator)
	delete(body)
	return ok && code >= 200 && code < 300
}

http_head :: proc(base_url, object_key: string, allocator := context.allocator) -> (size: u64, ok: bool) {
	code, body, cl, hok := http_do(base_url, "HEAD", object_key, "", nil, false, allocator)
	delete(body)
	if !hok || code != 200 || cl < 0 {
		return 0, false
	}
	return u64(cl), true
}

http_get_range :: proc(
	base_url, object_key: string,
	start, end_exclusive: u64,
	allocator := context.allocator,
) -> (
	data: [dynamic]u8,
	ok: bool,
) {
	if end_exclusive <= start {
		return nil, false
	}
	rh := fmt.tprintf("bytes=%d-%d", start, end_exclusive-1)
	code, body, _, gok := http_do(base_url, "GET", object_key, rh, nil, true, allocator)
	if !gok {
		delete(body)
		return nil, false
	}
	if code == 206 {
		if u64(len(body)) != end_exclusive - start {
			delete(body)
			return nil, false
		}
		return body, true
	}
	if code == 200 && end_exclusive <= u64(len(body)) {
		out := make([dynamic]u8, int(end_exclusive-start), allocator)
		copy(out[:], body[start:end_exclusive])
		delete(body)
		return out, true
	}
	delete(body)
	return nil, false
}

http_delete :: proc(base_url, object_key: string, allocator := context.allocator) -> bool {
	code, body, _, ok := http_do(base_url, "DELETE", object_key, "", nil, false, allocator)
	delete(body)
	return ok && (code == 200 || code == 204 || code == 404)
}
