package validation

import (
	"strconv"
	"strings"
)

// Central stores the text of an error as PostgreSQL text and its metadata as
// jsonb, and both refuse values that Go and protobuf accept. Central's insert
// then fails as an internal error, which the remote retries forever, so one
// such record would block every error queued behind it. Both sides check it
// first and refuse it as an invalid record: the remote's agent API answers
// INVALID_ARGUMENT and its sender quarantines it, and central's ingestion
// rejects it as a record error.
//
// This file is the same in monitor-remote (internal/validation) and
// monitor-central (internal/services), apart from the package clause, so the
// two sides cannot disagree on a record: monitor-platform's conformance
// workflow compares them (job regras-texto).

// Limits of PostgreSQL's numeric type, which holds the numbers of a jsonb
// value: digits before and after the decimal point, written without exponent.
const (
	maxNumericIntegerDigits  = 131072
	maxNumericFractionDigits = 16383
)

// What codeAt finds in a JSON string besides a \u escape.
const (
	plainByte    = -1
	closingQuote = -2
)

// hasNUL reports whether a value holds the NUL character, which text refuses.
func hasNUL(values ...string) bool {
	for _, value := range values {
		if strings.IndexByte(value, 0) >= 0 {
			return true
		}
	}
	return false
}

// storableJSON returns why jsonb would refuse raw, or "" if it accepts it:
// a \u0000 escape, an unpaired UTF-16 surrogate escape, or a number outside
// numeric. raw must be valid JSON (json.Valid).
func storableJSON(raw []byte) string {
	for i := 0; i < len(raw); i++ {
		var problem string
		switch c := raw[i]; {
		case c == '"':
			i, problem = jsonString(raw, i+1)
		case c == '-' || isDigit(c):
			i, problem = jsonNumber(raw, i)
			i-- // the loop moves past the number's last byte
		}
		if problem != "" {
			return problem
		}
	}
	return ""
}

// jsonString checks the string whose content starts at i and returns the
// index of its closing quote.
func jsonString(raw []byte, i int) (int, string) {
	highSurrogate := false
	for ; i < len(raw); i++ {
		code, last, ok := codeAt(raw, i)
		if !ok {
			return last, "metadata is not valid JSON"
		}
		if lowSurrogate := code >= 0xDC00 && code <= 0xDFFF; highSurrogate != lowSurrogate {
			return last, "metadata has an unpaired UTF-16 surrogate escape"
		}
		highSurrogate = code >= 0xD800 && code <= 0xDBFF
		switch code {
		case 0:
			return last, `metadata has a \u0000 escape`
		case closingQuote:
			return last, ""
		}
		i = last
	}
	return i, ""
}

// codeAt reads the string content at i: the code of a \u escape, closingQuote
// for the string's end, or plainByte. It returns the index of the last byte
// read.
func codeAt(raw []byte, i int) (code, last int, ok bool) {
	switch {
	case raw[i] == '"':
		return closingQuote, i, true
	case raw[i] != '\\':
		return plainByte, i, true
	case i+1 < len(raw) && raw[i+1] != 'u':
		return plainByte, i + 1, true
	case i+6 > len(raw):
		return 0, len(raw) - 1, false
	}
	value, err := strconv.ParseUint(string(raw[i+2:i+6]), 16, 16)
	return int(value), i + 5, err == nil
}

// jsonNumber checks the number that starts at i and returns the index of the
// byte after it.
func jsonNumber(raw []byte, i int) (int, string) {
	if raw[i] == '-' {
		i++
	}
	end := digitsEnd(raw, i)
	integer := len(strings.TrimLeft(string(raw[i:end]), "0"))
	i = end
	fraction := 0
	if i < len(raw) && raw[i] == '.' {
		end = digitsEnd(raw, i+1)
		fraction, i = end-(i+1), end
	}
	exponent := 0
	if i < len(raw) && (raw[i] == 'e' || raw[i] == 'E') {
		exponent, i = jsonExponent(raw, i+1)
	}
	if integer+exponent > maxNumericIntegerDigits || fraction-exponent > maxNumericFractionDigits {
		return i, "metadata has a number outside PostgreSQL's numeric range"
	}
	return i, ""
}

// jsonExponent reads the exponent that starts at i, after the 'e', and
// returns it with the index after it. Past numeric's range its exact value is
// moot, so it is capped.
func jsonExponent(raw []byte, i int) (exponent, end int) {
	sign := 1
	if i < len(raw) && (raw[i] == '-' || raw[i] == '+') {
		if raw[i] == '-' {
			sign = -1
		}
		i++
	}
	end = digitsEnd(raw, i)
	for _, c := range raw[i:end] {
		exponent = min(exponent*10+int(c-'0'), 10*maxNumericIntegerDigits)
	}
	return sign * exponent, end
}

func digitsEnd(raw []byte, i int) int {
	for i < len(raw) && isDigit(raw[i]) {
		i++
	}
	return i
}

func isDigit(c byte) bool { return c >= '0' && c <= '9' }
