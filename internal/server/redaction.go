package server

import (
	"strings"
)

var redactedArg = []byte("(redacted)")

// redactArgs 返回脱敏后的参数副本（用于 MONITOR / SLOWLOG）。
func redactArgs(cmd string, args [][]byte) [][]byte {
	cmd = strings.ToUpper(cmd)
	switch cmd {
	case "AUTH":
		return redactAll(args)
	case "HELLO":
		return redactHello(args)
	case "ACL":
		return redactACL(args)
	case "MIGRATE":
		return redactMigrate(args)
	case "CONFIG":
		return redactConfig(args)
	default:
		return args
	}
}

func redactAll(args [][]byte) [][]byte {
	out := make([][]byte, len(args))
	for i := range out {
		out[i] = redactedArg
	}
	return out
}

func redactHello(args [][]byte) [][]byte {
	out := make([][]byte, len(args))
	copy(out, args)
	for i := range out {
		if strings.EqualFold(string(out[i]), "AUTH") {
			if i+1 < len(out) {
				out[i+1] = redactedArg
			}
			if i+2 < len(out) {
				out[i+2] = redactedArg
			}
		}
	}
	return out
}

func redactACL(args [][]byte) [][]byte {
	out := make([][]byte, len(args))
	copy(out, args)
	if len(out) == 0 || !strings.EqualFold(string(out[0]), "SETUSER") {
		return out
	}
	for i := 2; i < len(out); i++ {
		if isACLPasswordRule(out[i]) {
			out[i] = redactedArg
		}
	}
	return out
}

func isACLPasswordRule(arg []byte) bool {
	if len(arg) == 0 {
		return false
	}
	switch arg[0] {
	case '>', '<', '#', '!':
		return true
	default:
		return false
	}
}

func redactMigrate(args [][]byte) [][]byte {
	out := make([][]byte, len(args))
	copy(out, args)
	for i := 5; i < len(out); i++ {
		opt := strings.ToUpper(string(out[i]))
		switch opt {
		case "AUTH":
			if i+1 < len(out) {
				out[i+1] = redactedArg
				i++
			}
		case "AUTH2":
			if i+1 < len(out) {
				out[i+1] = redactedArg
			}
			if i+2 < len(out) {
				out[i+2] = redactedArg
			}
			i += 2
		}
	}
	return out
}

func redactConfig(args [][]byte) [][]byte {
	out := make([][]byte, len(args))
	copy(out, args)
	if len(out) < 3 || !strings.EqualFold(string(out[0]), "SET") {
		return out
	}
	param := strings.ToLower(string(out[1]))
	if param == "masterauth" || param == "masteruser" || param == "requirepass" {
		out[2] = redactedArg
	}
	return out
}
