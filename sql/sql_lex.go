package sql

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
)

// TokenKind identifies the lexical class of a Token.
type TokenKind int

// Token kinds. Keywords are folded ASCII case-insensitively at lex time.
const (
	TokEOF TokenKind = iota
	TokIdent
	TokInteger
	TokReal
	TokText // raw '...' span; '' unescaped by the parser
	TokBlob // hex digits of X'AB12'

	// Keywords.
	TokKwSelect
	TokKwFrom
	TokKwWhere
	TokKwInsert
	TokKwInto
	TokKwValues
	TokKwUpdate
	TokKwSet
	TokKwDelete
	TokKwCreate
	TokKwTable
	TokKwDrop
	TokKwPrimary
	TokKwKey
	TokKwNot
	TokKwNull
	TokKwDefault
	TokKwAnd
	TokKwOr
	TokKwAs
	TokKwOrder
	TokKwBy
	TokKwLimit
	TokKwOffset
	TokKwAsc
	TokKwDesc
	TokKwJoin
	TokKwInner
	TokKwOn
	TokKwGroup
	TokKwHaving
	TokKwDistinct
	TokKwIs
	TokKwIn
	TokKwLike
	TokKwBetween
	TokKwBegin
	TokKwCommit
	TokKwRollback
	TokKwTransaction
	TokKwFor
	TokKwSavepoint
	TokKwRelease
	TokKwIndex
	TokKwUnique
	TokKwExplain

	// Symbols.
	TokLParen
	TokRParen
	TokComma
	TokSemicolon
	TokDot
	TokStar
	TokEq
	TokNeq // != and <>
	TokLt
	TokLte
	TokGt
	TokGte
	TokPlus
	TokMinus
	TokSlash
	TokPercent
	TokConcat // ||
)

// Token is one lexical token plus its source span. Spans borrow the input
// string; Quoted marks quoted identifiers ("...", `...`, [...]).
type Token struct {
	Kind   TokenKind
	Span   string
	Quoted bool
}

// Lex errors: only malformed literals/comments/characters.
var (
	// ErrLex is the base class for all lexer errors.
	ErrLex = errors.New("sql: lex error")
	// ErrUnterminatedString reports a missing closing quote on a text/TEXT blob literal.
	ErrUnterminatedString = fmt.Errorf("%w: unterminated string", ErrLex)
	// ErrUnterminatedQuotedIdent reports an unclosed quoted identifier.
	ErrUnterminatedQuotedIdent = fmt.Errorf("%w: unterminated quoted identifier", ErrLex)
	// ErrUnterminatedComment reports an unclosed /* block comment.
	ErrUnterminatedComment = fmt.Errorf("%w: unterminated comment", ErrLex)
	// ErrBadNumber reports an out-of-range integer or malformed real literal.
	ErrBadNumber = fmt.Errorf("%w: bad number", ErrLex)
	// ErrBadBlob reports an odd-length or non-hex X'...' literal.
	ErrBadBlob = fmt.Errorf("%w: bad blob", ErrLex)
	// ErrBadChar reports a byte that cannot start any token.
	ErrBadChar = fmt.Errorf("%w: bad character", ErrLex)
)

type keywordEntry struct {
	word string
	kind TokenKind
}

var keywords = [...]keywordEntry{
	{"select", TokKwSelect},
	{"from", TokKwFrom},
	{"where", TokKwWhere},
	{"insert", TokKwInsert},
	{"into", TokKwInto},
	{"values", TokKwValues},
	{"update", TokKwUpdate},
	{"set", TokKwSet},
	{"delete", TokKwDelete},
	{"create", TokKwCreate},
	{"table", TokKwTable},
	{"drop", TokKwDrop},
	{"primary", TokKwPrimary},
	{"key", TokKwKey},
	{"not", TokKwNot},
	{"null", TokKwNull},
	{"default", TokKwDefault},
	{"and", TokKwAnd},
	{"or", TokKwOr},
	{"as", TokKwAs},
	{"order", TokKwOrder},
	{"by", TokKwBy},
	{"limit", TokKwLimit},
	{"offset", TokKwOffset},
	{"asc", TokKwAsc},
	{"desc", TokKwDesc},
	{"join", TokKwJoin},
	{"inner", TokKwInner},
	{"on", TokKwOn},
	{"group", TokKwGroup},
	{"having", TokKwHaving},
	{"distinct", TokKwDistinct},
	{"is", TokKwIs},
	{"in", TokKwIn},
	{"like", TokKwLike},
	{"between", TokKwBetween},
	{"begin", TokKwBegin},
	{"commit", TokKwCommit},
	{"rollback", TokKwRollback},
	{"transaction", TokKwTransaction},
	{"for", TokKwFor},
	{"savepoint", TokKwSavepoint},
	{"release", TokKwRelease},
	{"index", TokKwIndex},
	{"unique", TokKwUnique},
	{"explain", TokKwExplain},
}

func lookupKeyword(word string) (TokenKind, bool) {
	for _, kw := range keywords {
		if len(kw.word) != len(word) {
			continue
		}
		if asciiEqualFold(kw.word, word) {
			return kw.kind, true
		}
	}
	return 0, false
}

// asciiEqualFold reports ASCII-only case-insensitive equality, matching
// Zig's std.ascii.eqlIgnoreCase (no Unicode folding).
func asciiEqualFold(a, b string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := 0; i < len(a); i++ {
		ca, cb := a[i], b[i]
		if ca >= 'A' && ca <= 'Z' {
			ca += 'a' - 'A'
		}
		if cb >= 'A' && cb <= 'Z' {
			cb += 'a' - 'A'
		}
		if ca != cb {
			return false
		}
	}
	return true
}

func isASCIIAlpha(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
}

func isASCIIDigit(c byte) bool { return c >= '0' && c <= '9' }

func isASCIIHex(c byte) bool {
	return isASCIIDigit(c) || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')
}

func isASCIISpace(c byte) bool {
	return c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\x0b' || c == '\x0c'
}

func isIdentStart(c byte) bool { return isASCIIAlpha(c) || c == '_' }

func isIdentChar(c byte) bool {
	return isASCIIAlpha(c) || isASCIIDigit(c) || c == '_' || c == '$'
}

// Lex tokenizes src and appends a trailing TokEOF token. Tokens borrow
// slices of src. Only malformed literals/comments/characters return errors.
func Lex(src string) ([]Token, error) {
	out := make([]Token, 0, len(src)/4+1)
	i := 0
	for i < len(src) {
		c := src[i]
		// Whitespace.
		if isASCIISpace(c) {
			i++
			continue
		}
		// Line comment.
		if c == '-' && i+1 < len(src) && src[i+1] == '-' {
			i += 2
			for i < len(src) && src[i] != '\n' {
				i++
			}
			continue
		}
		// Block comment (non-nesting, like SQLite).
		if c == '/' && i+1 < len(src) && src[i+1] == '*' {
			i += 2
			for {
				if i+1 >= len(src) {
					return nil, ErrUnterminatedComment
				}
				if src[i] == '*' && src[i+1] == '/' {
					i += 2
					break
				}
				i++
			}
			continue
		}
		// String literal (span excludes quotes; '' doubling validated).
		if c == '\'' {
			start := i + 1
			i++
			for {
				if i >= len(src) {
					return nil, ErrUnterminatedString
				}
				if src[i] == '\'' {
					if i+1 < len(src) && src[i+1] == '\'' {
						i += 2
						continue
					}
					break
				}
				i++
			}
			out = append(out, Token{Kind: TokText, Span: src[start:i]})
			i++ // closing quote
			continue
		}
		// Quoted identifiers: "...", `...`, [...].
		if c == '"' || c == '`' || c == '[' {
			closeCh := c
			if c == '[' {
				closeCh = ']'
			}
			start := i + 1
			i++
			for {
				if i >= len(src) {
					return nil, ErrUnterminatedQuotedIdent
				}
				if src[i] == closeCh {
					// "" doubling inside double-quoted identifiers.
					if closeCh == '"' && i+1 < len(src) && src[i+1] == '"' {
						i += 2
						continue
					}
					break
				}
				i++
			}
			raw := src[start:i]
			i++
			out = append(out, Token{Kind: TokIdent, Span: raw, Quoted: true})
			continue
		}
		// Numbers: digits with optional fraction / exponent.
		if isASCIIDigit(c) || (c == '.' && i+1 < len(src) && isASCIIDigit(src[i+1])) {
			start := i
			isReal := false
			for i < len(src) && isASCIIDigit(src[i]) {
				i++
			}
			if i < len(src) && src[i] == '.' {
				isReal = true
				i++
				for i < len(src) && isASCIIDigit(src[i]) {
					i++
				}
			}
			if i < len(src) && (src[i] == 'e' || src[i] == 'E') {
				j := i + 1
				k := j
				if k < len(src) && (src[k] == '+' || src[k] == '-') {
					k++
				}
				if k < len(src) && isASCIIDigit(src[k]) {
					isReal = true
					i = k + 1
					for i < len(src) && isASCIIDigit(src[i]) {
						i++
					}
				}
			}
			span := src[start:i]
			if isReal {
				if _, err := strconv.ParseFloat(span, 64); err != nil {
					return nil, ErrBadNumber
				}
				out = append(out, Token{Kind: TokReal, Span: span})
			} else {
				if _, err := strconv.ParseInt(span, 10, 64); err != nil {
					return nil, ErrBadNumber
				}
				out = append(out, Token{Kind: TokInteger, Span: span})
			}
			continue
		}
		// Bare identifiers / keywords; X'..' blob prefix handled here.
		if isIdentStart(c) {
			start := i
			for i < len(src) && isIdentChar(src[i]) {
				i++
			}
			word := src[start:i]
			// X'AB12' blob literal (exactly X/x + string, no space).
			if len(word) == 1 && (word[0] == 'x' || word[0] == 'X') && i < len(src) && src[i] == '\'' {
				i++
				hstart := i
				for i < len(src) && src[i] != '\'' {
					i++
				}
				if i >= len(src) {
					return nil, ErrUnterminatedString
				}
				hex := src[hstart:i]
				if len(hex)%2 != 0 {
					return nil, ErrBadBlob
				}
				for j := 0; j < len(hex); j++ {
					if !isASCIIHex(hex[j]) {
						return nil, ErrBadBlob
					}
				}
				out = append(out, Token{Kind: TokBlob, Span: hex})
				i++ // closing quote
				continue
			}
			if k, ok := lookupKeyword(word); ok {
				out = append(out, Token{Kind: k, Span: word})
			} else {
				out = append(out, Token{Kind: TokIdent, Span: word})
			}
			continue
		}
		// Two-char symbols first.
		if i+1 < len(src) {
			two := src[i : i+2]
			switch two {
			case "!=", "<>":
				out = append(out, Token{Kind: TokNeq, Span: two})
				i += 2
				continue
			case "<=":
				out = append(out, Token{Kind: TokLte, Span: two})
				i += 2
				continue
			case ">=":
				out = append(out, Token{Kind: TokGte, Span: two})
				i += 2
				continue
			case "||":
				out = append(out, Token{Kind: TokConcat, Span: two})
				i += 2
				continue
			}
		}
		var kind TokenKind
		switch c {
		case '(':
			kind = TokLParen
		case ')':
			kind = TokRParen
		case ',':
			kind = TokComma
		case ';':
			kind = TokSemicolon
		case '.':
			kind = TokDot
		case '*':
			kind = TokStar
		case '=':
			kind = TokEq
		case '<':
			kind = TokLt
		case '>':
			kind = TokGt
		case '+':
			kind = TokPlus
		case '-':
			kind = TokMinus
		case '/':
			kind = TokSlash
		case '%':
			kind = TokPercent
		default:
			return nil, ErrBadChar
		}
		out = append(out, Token{Kind: kind, Span: src[i : i+1]})
		i++
	}
	out = append(out, Token{Kind: TokEOF, Span: ""})
	return out, nil
}

// UnescapeText collapses SQL string-literal ” doubling into single quotes.
func UnescapeText(span string) string {
	if !strings.Contains(span, "''") {
		return span
	}
	var b strings.Builder
	b.Grow(len(span))
	for i := 0; i < len(span); {
		if span[i] == '\'' && i+1 < len(span) && span[i+1] == '\'' {
			b.WriteByte('\'')
			i += 2
		} else {
			b.WriteByte(span[i])
			i++
		}
	}
	return b.String()
}

// DecodeBlob decodes a validated hex span into bytes. Invalid hex (or an
// odd length) returns ErrBadBlob.
func DecodeBlob(hex string) ([]byte, error) {
	if len(hex)%2 != 0 {
		return nil, ErrBadBlob
	}
	out := make([]byte, len(hex)/2)
	for i := range out {
		hi, ok1 := hexNibble(hex[2*i])
		lo, ok2 := hexNibble(hex[2*i+1])
		if !ok1 || !ok2 {
			return nil, ErrBadBlob
		}
		out[i] = hi<<4 | lo
	}
	return out, nil
}

func hexNibble(c byte) (byte, bool) {
	switch {
	case c >= '0' && c <= '9':
		return c - '0', true
	case c >= 'a' && c <= 'f':
		return c - 'a' + 10, true
	case c >= 'A' && c <= 'F':
		return c - 'A' + 10, true
	default:
		return 0, false
	}
}
