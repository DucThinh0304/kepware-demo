package com.fpt.kepware.service.alert;

import java.io.Serial;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import com.fpt.kepware.exception.AlertRuleException;

/**
 * Allowlist-only expression lexer, recursive-descent parser, and AST evaluator.
 *
 * <p>Replaces unrestricted MVEL reflection/execution with a closed grammar that supports only:
 * <ul>
 *   <li>Numeric, boolean, string, and null literals</li>
 *   <li>Variable identifiers and {@code signals['...']} / {@code prev['...']} string-keyed lookups</li>
 *   <li>Arithmetic, comparison, logical ({@code &&}, {@code ||}, {@code !}, {@code and}, {@code or}, {@code not}),
 *       and ternary ({@code ? :}) operators</li>
 *   <li>Whitelisted {@link MvelMathHelpers} functions</li>
 *   <li>Whitelisted side-effect-free string methods ({@code toString}, {@code contains}, {@code startsWith},
 *       {@code endsWith}, {@code toLowerCase}, {@code toUpperCase}, {@code trim}, {@code length}, {@code isEmpty})</li>
 * </ul>
 * Arbitrary property access (e.g. {@code .class}), reflection, class loading, loops, assignments, comments,
 * regex {@code .matches(...)}, and arbitrary Java method invocation are structurally impossible.
 */
final class SafeExpressionEngine {

    private static final int MAX_AST_DEPTH = 64;

    private static final Set<String> RESERVED_CONTEXT_KEYS = Set.of(
            "signals", "prev", "channel", "asset", "device", "publishMode", "timestamp", "rowIndex",
            "true", "false", "null", "nil", "and", "or", "not"
    );

    private static final Set<String> ALLOWED_FUNCTIONS = Set.of(
            "abs", "min", "max", "round", "floor", "ceil", "sqrt", "pow", "avg", "coalesce"
    );

    private static final Map<String, Integer> ALLOWED_METHODS = Map.of(
            "toString", 0,
            "contains", 1,
            "startsWith", 1,
            "endsWith", 1,
            "toLowerCase", 0,
            "toUpperCase", 0,
            "trim", 0,
            "length", 0,
            "isEmpty", 0
    );

    private static final Set<String> FORBIDDEN_KEYWORDS = Set.of(
            "Runtime", "ProcessBuilder", "System", "Class", "Thread", "ThreadGroup", "ClassLoader",
            "SecurityManager", "Unsafe", "ScriptEngine", "ScriptEngineManager", "MVEL", "Compiler",
            "Method", "Field", "Constructor", "File", "Files", "Paths", "Path", "URL", "URI",
            "Socket", "ServerSocket", "HttpClient",
            "java", "javax", "jakarta", "sun", "jdk",
            "new", "import", "package", "for", "while", "do", "foreach", "def", "function",
            "try", "catch", "finally", "throw", "synchronized", "return", "if", "else",
            "switch", "case", "with", "isdef", "instanceof", "class", "this", "super"
    );

    private SafeExpressionEngine() {
    }

    record ParsedExpression(ExprNode root, Set<String> referencedSignals) {
    }

    static final class MissingValueException extends RuntimeException {
        @Serial
        private static final long serialVersionUID = 1L;
    }

    static ParsedExpression parse(String expression) {
        List<Token> tokens = tokenize(expression);
        Parser parser = new Parser(tokens);
        ExprNode root = parser.parseFullExpression();
        return new ParsedExpression(root, Collections.unmodifiableSet(parser.referencedSignals));
    }

    // ---- Tokens & Lexer ----

    private enum TokenType {
        NUMBER, STRING, BOOLEAN, NULL, IDENT,
        LPAREN, RPAREN, LBRACKET, RBRACKET, COMMA, DOT, QUESTION, COLON,
        PLUS, MINUS, STAR, SLASH, PERCENT,
        BANG, AND, OR,
        EQ, NEQ, LT, LTE, GT, GTE,
        EOF
    }

    private record Token(TokenType type, String text, Object literal, int pos) {
    }

    private static List<Token> tokenize(String input) {
        List<Token> tokens = new ArrayList<>();
        int len = input.length();
        int i = 0;

        while (i < len) {
            char c = input.charAt(i);
            if (Character.isWhitespace(c)) {
                i++;
                continue;
            }

            // Reject comments explicitly to prevent parser differentials or obfuscation
            if (c == '/' && i + 1 < len) {
                char next = input.charAt(i + 1);
                if (next == '/' || next == '*') {
                    throw AlertRuleException.unsafeExpression("Comments are not permitted in MVEL rules");
                }
            }

            if (c == ';') {
                throw AlertRuleException.unsafeExpression(
                        "Semicolons and multi-statement expressions are not permitted in MVEL rules");
            }
            if (c == '{' || c == '}') {
                throw AlertRuleException.unsafeExpression(
                        "Braces and code blocks are not permitted in MVEL rules");
            }

            // String literals
            if (c == '\'' || c == '"') {
                int start = i;
                char quote = c;
                i++;
                StringBuilder sb = new StringBuilder();
                boolean closed = false;
                while (i < len) {
                    char sc = input.charAt(i++);
                    if (sc == '\\') {
                        if (i >= len) {
                            throw AlertRuleException.invalidExpression("Unterminated escape sequence in string literal");
                        }
                        char esc = input.charAt(i++);
                        switch (esc) {
                            case '\\' -> sb.append('\\');
                            case '\'' -> sb.append('\'');
                            case '"' -> sb.append('"');
                            case 'n' -> sb.append('\n');
                            case 'r' -> sb.append('\r');
                            case 't' -> sb.append('\t');
                            default -> sb.append(esc);
                        }
                    } else if (sc == quote) {
                        closed = true;
                        break;
                    } else {
                        sb.append(sc);
                    }
                }
                if (!closed) {
                    throw AlertRuleException.invalidExpression("Unterminated string literal in MVEL expression");
                }
                tokens.add(new Token(TokenType.STRING, sb.toString(), sb.toString(), start));
                continue;
            }

            // Numbers (digits, or leading dot followed by a digit)
            if (isDigit(c) || (c == '.' && i + 1 < len && isDigit(input.charAt(i + 1)))) {
                int start = i;
                boolean hasDot = false;
                boolean hasExp = false;
                while (i < len) {
                    char nc = input.charAt(i);
                    if (isDigit(nc)) {
                        i++;
                    } else if (nc == '.' && !hasDot && !hasExp) {
                        hasDot = true;
                        i++;
                    } else if ((nc == 'e' || nc == 'E') && !hasExp) {
                        hasExp = true;
                        i++;
                        if (i < len && (input.charAt(i) == '+' || input.charAt(i) == '-')) {
                            i++;
                        }
                    } else {
                        break;
                    }
                }
                String rawNum = input.substring(start, i);
                double parsed;
                try {
                    parsed = Double.parseDouble(rawNum);
                    if (Double.isNaN(parsed) || Double.isInfinite(parsed)) {
                        throw AlertRuleException.invalidExpression("Non-finite numeric literal: " + rawNum);
                    }
                } catch (NumberFormatException e) {
                    throw AlertRuleException.invalidExpression("Invalid numeric literal: " + rawNum, e);
                }
                tokens.add(new Token(TokenType.NUMBER, rawNum, parsed, start));
                continue;
            }

            // Identifiers & keywords
            if (isIdentStart(c)) {
                int start = i;
                i++;
                while (i < len && isIdentPart(input.charAt(i))) {
                    i++;
                }
                String ident = input.substring(start, i);
                switch (ident) {
                    case "true" -> tokens.add(new Token(TokenType.BOOLEAN, ident, Boolean.TRUE, start));
                    case "false" -> tokens.add(new Token(TokenType.BOOLEAN, ident, Boolean.FALSE, start));
                    case "null", "nil" -> tokens.add(new Token(TokenType.NULL, ident, null, start));
                    case "and" -> tokens.add(new Token(TokenType.AND, ident, null, start));
                    case "or" -> tokens.add(new Token(TokenType.OR, ident, null, start));
                    case "not" -> tokens.add(new Token(TokenType.BANG, ident, null, start));
                    default -> {
                        if (FORBIDDEN_KEYWORDS.contains(ident)) {
                            throw AlertRuleException.unsafeExpression(
                                    "Forbidden identifier or construct detected in MVEL expression: " + ident);
                        }
                        tokens.add(new Token(TokenType.IDENT, ident, null, start));
                    }
                }
                continue;
            }

            // Two-character and single-character operators
            char next = (i + 1 < len) ? input.charAt(i + 1) : '\0';
            switch (c) {
                case '(' -> { tokens.add(new Token(TokenType.LPAREN, "(", null, i)); i++; }
                case ')' -> { tokens.add(new Token(TokenType.RPAREN, ")", null, i)); i++; }
                case '[' -> { tokens.add(new Token(TokenType.LBRACKET, "[", null, i)); i++; }
                case ']' -> { tokens.add(new Token(TokenType.RBRACKET, "]", null, i)); i++; }
                case ',' -> { tokens.add(new Token(TokenType.COMMA, ",", null, i)); i++; }
                case '.' -> { tokens.add(new Token(TokenType.DOT, ".", null, i)); i++; }
                case '?' -> { tokens.add(new Token(TokenType.QUESTION, "?", null, i)); i++; }
                case ':' -> { tokens.add(new Token(TokenType.COLON, ":", null, i)); i++; }
                case '=' -> {
                    if (next == '=') {
                        tokens.add(new Token(TokenType.EQ, "==", null, i));
                        i += 2;
                    } else {
                        throw AlertRuleException.unsafeExpression(
                                "Assignment operators are not permitted in MVEL rules (use == for equality)");
                    }
                }
                case '!' -> {
                    if (next == '=') {
                        tokens.add(new Token(TokenType.NEQ, "!=", null, i));
                        i += 2;
                    } else {
                        tokens.add(new Token(TokenType.BANG, "!", null, i));
                        i++;
                    }
                }
                case '<' -> {
                    if (next == '=') {
                        tokens.add(new Token(TokenType.LTE, "<=", null, i));
                        i += 2;
                    } else {
                        tokens.add(new Token(TokenType.LT, "<", null, i));
                        i++;
                    }
                }
                case '>' -> {
                    if (next == '=') {
                        tokens.add(new Token(TokenType.GTE, ">=", null, i));
                        i += 2;
                    } else {
                        tokens.add(new Token(TokenType.GT, ">", null, i));
                        i++;
                    }
                }
                case '&' -> {
                    if (next == '&') {
                        tokens.add(new Token(TokenType.AND, "&&", null, i));
                        i += 2;
                    } else if (next == '=') {
                        throw AlertRuleException.unsafeExpression(
                                "Assignment operators are not permitted in MVEL rules");
                    } else {
                        throw AlertRuleException.unsafeExpression("Bitwise '&' operator is not permitted in MVEL rules");
                    }
                }
                case '|' -> {
                    if (next == '|') {
                        tokens.add(new Token(TokenType.OR, "||", null, i));
                        i += 2;
                    } else if (next == '=') {
                        throw AlertRuleException.unsafeExpression(
                                "Assignment operators are not permitted in MVEL rules");
                    } else {
                        throw AlertRuleException.unsafeExpression("Bitwise '|' operator is not permitted in MVEL rules");
                    }
                }
                case '+', '-', '*', '/', '%' -> {
                    if (next == '=') {
                        throw AlertRuleException.unsafeExpression(
                                "Assignment operators are not permitted in MVEL rules");
                    }
                    TokenType type = switch (c) {
                        case '+' -> TokenType.PLUS;
                        case '-' -> TokenType.MINUS;
                        case '*' -> TokenType.STAR;
                        case '/' -> TokenType.SLASH;
                        default -> TokenType.PERCENT;
                    };
                    tokens.add(new Token(type, String.valueOf(c), null, i));
                    i++;
                }
                case '^' -> throw AlertRuleException.unsafeExpression(
                        next == '='
                                ? "Assignment operators are not permitted in MVEL rules"
                                : "Bitwise '^' operator is not permitted in MVEL rules");
                default -> throw AlertRuleException.unsafeExpression(
                        "Unsupported character '" + c + "' in MVEL expression at position " + i);
            }
        }

        tokens.add(new Token(TokenType.EOF, "", null, len));
        return tokens;
    }

    private static boolean isDigit(char c) {
        return c >= '0' && c <= '9';
    }

    private static boolean isIdentStart(char c) {
        return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || c == '_';
    }

    private static boolean isIdentPart(char c) {
        return isIdentStart(c) || isDigit(c);
    }

    // ---- Recursive-Descent Parser ----

    private static final class Parser {
        private final List<Token> tokens;
        private final Set<String> referencedSignals = new LinkedHashSet<>();
        private int pos = 0;
        private int depth = 0;

        Parser(List<Token> tokens) {
            this.tokens = tokens;
        }

        ExprNode parseFullExpression() {
            ExprNode expr = parseTernary();
            if (peek().type() != TokenType.EOF) {
                throw AlertRuleException.invalidExpression(
                        "Unexpected token '" + peek().text() + "' in MVEL expression at position " + peek().pos());
            }
            return expr;
        }

        private ExprNode parseTernary() {
            enter();
            try {
                ExprNode condition = parseOr();
                if (match(TokenType.QUESTION)) {
                    ExprNode whenTrue = parseTernary();
                    expect(TokenType.COLON, "Expected ':' in ternary expression");
                    ExprNode whenFalse = parseTernary();
                    return new TernaryNode(condition, whenTrue, whenFalse);
                }
                return condition;
            } finally {
                exit();
            }
        }

        private ExprNode parseOr() {
            ExprNode left = parseAnd();
            while (match(TokenType.OR)) {
                ExprNode right = parseAnd();
                left = new LogicalNode(TokenType.OR, left, right);
            }
            return left;
        }

        private ExprNode parseAnd() {
            ExprNode left = parseEquality();
            while (match(TokenType.AND)) {
                ExprNode right = parseEquality();
                left = new LogicalNode(TokenType.AND, left, right);
            }
            return left;
        }

        private ExprNode parseEquality() {
            ExprNode left = parseRelational();
            while (peek().type() == TokenType.EQ || peek().type() == TokenType.NEQ) {
                TokenType op = advance().type();
                ExprNode right = parseRelational();
                left = new BinaryNode(op, left, right);
            }
            return left;
        }

        private ExprNode parseRelational() {
            ExprNode left = parseAdditive();
            while (peek().type() == TokenType.LT
                    || peek().type() == TokenType.LTE
                    || peek().type() == TokenType.GT
                    || peek().type() == TokenType.GTE) {
                TokenType op = advance().type();
                ExprNode right = parseAdditive();
                left = new BinaryNode(op, left, right);
            }
            return left;
        }

        private ExprNode parseAdditive() {
            ExprNode left = parseMultiplicative();
            while (peek().type() == TokenType.PLUS || peek().type() == TokenType.MINUS) {
                TokenType op = advance().type();
                ExprNode right = parseMultiplicative();
                left = new BinaryNode(op, left, right);
            }
            return left;
        }

        private ExprNode parseMultiplicative() {
            ExprNode left = parseUnary();
            while (peek().type() == TokenType.STAR
                    || peek().type() == TokenType.SLASH
                    || peek().type() == TokenType.PERCENT) {
                TokenType op = advance().type();
                ExprNode right = parseUnary();
                left = new BinaryNode(op, left, right);
            }
            return left;
        }

        private ExprNode parseUnary() {
            enter();
            try {
                if (peek().type() == TokenType.BANG
                        || peek().type() == TokenType.MINUS
                        || peek().type() == TokenType.PLUS) {
                    TokenType op = advance().type();
                    ExprNode operand = parseUnary();
                    return new UnaryNode(op, operand);
                }
                return parsePostfix();
            } finally {
                exit();
            }
        }

        private ExprNode parsePostfix() {
            ExprNode expr = parsePrimary();
            while (true) {
                if (match(TokenType.DOT)) {
                    Token member = peek();
                    if (member.type() != TokenType.IDENT) {
                        throw AlertRuleException.invalidExpression(
                                "Expected method name after '.' at position " + member.pos());
                    }
                    advance();
                    if (!match(TokenType.LPAREN)) {
                        throw AlertRuleException.unsafeExpression(
                                "Property access '." + member.text() + "' is not permitted in MVEL rules");
                    }
                    Integer expectedArity = ALLOWED_METHODS.get(member.text());
                    if (expectedArity == null) {
                        throw AlertRuleException.unsafeExpression(
                                "Method call '." + member.text() + "()' is not permitted in MVEL rules");
                    }
                    List<ExprNode> args = parseArgumentList();
                    if (args.size() != expectedArity) {
                        throw AlertRuleException.invalidExpression(
                                "Method '." + member.text() + "()' expects " + expectedArity
                                        + " argument(s), got " + args.size());
                    }
                    expr = new MethodCallNode(expr, member.text(), args);
                } else if (peek().type() == TokenType.LBRACKET) {
                    throw AlertRuleException.unsafeExpression(
                            "Bracket indexing is only permitted on 'signals' or 'prev' maps with string keys");
                } else {
                    break;
                }
            }
            return expr;
        }

        private ExprNode parsePrimary() {
            enter();
            try {
                Token tok = peek();
                return switch (tok.type()) {
                    case NUMBER, STRING, BOOLEAN, NULL -> {
                        advance();
                        yield new LiteralNode(tok.literal());
                    }
                    case LPAREN -> {
                        advance();
                        ExprNode inner = parseTernary();
                        expect(TokenType.RPAREN, "Unbalanced '(' in MVEL expression");
                        yield inner;
                    }
                    case IDENT -> parseIdentifierPrimary();
                    default -> throw AlertRuleException.invalidExpression(
                            "Unexpected token '" + tok.text() + "' in MVEL expression at position " + tok.pos());
                };
            } finally {
                exit();
            }
        }

        private ExprNode parseIdentifierPrimary() {
            Token ident = advance();
            String name = ident.text();

            // Whitelisted function call: fn(arg1, ...)
            if (match(TokenType.LPAREN)) {
                if (!ALLOWED_FUNCTIONS.contains(name)) {
                    throw AlertRuleException.unsafeExpression(
                            "Function call '" + name + "()' is not permitted in MVEL rules");
                }
                List<ExprNode> args = parseArgumentList();
                validateFunctionArity(name, args.size());
                return new FunctionCallNode(name, args);
            }

            // String-keyed map lookup: signals['...'] or prev['...']
            if (match(TokenType.LBRACKET)) {
                if (!"signals".equals(name) && !"prev".equals(name)) {
                    throw AlertRuleException.unsafeExpression(
                            "Bracket indexing is only permitted on 'signals' or 'prev', not '" + name + "'");
                }
                Token keyToken = peek();
                if (keyToken.type() != TokenType.STRING) {
                    throw AlertRuleException.unsafeExpression(
                            "Map key for '" + name + "' must be a string literal");
                }
                advance();
                expect(TokenType.RBRACKET, "Unbalanced '[' in MVEL expression");
                String key = (String) keyToken.literal();
                referencedSignals.add(key);
                return new MapLookupNode(name, key);
            }

            if (!RESERVED_CONTEXT_KEYS.contains(name)) {
                referencedSignals.add(name);
            }
            return new VariableNode(name);
        }

        private List<ExprNode> parseArgumentList() {
            List<ExprNode> args = new ArrayList<>();
            if (!match(TokenType.RPAREN)) {
                do {
                    args.add(parseTernary());
                } while (match(TokenType.COMMA));
                expect(TokenType.RPAREN, "Unbalanced '(' in argument list");
            }
            return List.copyOf(args);
        }

        private static void validateFunctionArity(String name, int count) {
            switch (name) {
                case "abs", "round", "floor", "ceil", "sqrt" -> {
                    if (count != 1) {
                        throw AlertRuleException.invalidExpression(
                                "Function '" + name + "' expects 1 argument, got " + count);
                    }
                }
                case "min", "max", "pow", "coalesce" -> {
                    if (count != 2) {
                        throw AlertRuleException.invalidExpression(
                                "Function '" + name + "' expects 2 arguments, got " + count);
                    }
                }
                case "avg" -> {
                    if (count < 1) {
                        throw AlertRuleException.invalidExpression("Function 'avg' requires at least 1 argument");
                    }
                }
                default -> throw AlertRuleException.unsafeExpression("Unsupported function: " + name);
            }
        }

        private Token peek() {
            return tokens.get(pos);
        }

        private Token advance() {
            Token current = tokens.get(pos);
            if (pos < tokens.size() - 1) {
                pos++;
            }
            return current;
        }

        private boolean match(TokenType type) {
            if (peek().type() == type) {
                advance();
                return true;
            }
            return false;
        }

        private void expect(TokenType type, String errorMessage) {
            if (!match(type)) {
                throw AlertRuleException.invalidExpression(errorMessage);
            }
        }

        private void enter() {
            if (++depth > MAX_AST_DEPTH) {
                throw AlertRuleException.invalidExpression(
                        "Expression nesting exceeds maximum depth of " + MAX_AST_DEPTH);
            }
        }

        private void exit() {
            depth--;
        }
    }

    // ---- AST Nodes ----

    sealed interface ExprNode extends Serializable
            permits LiteralNode, VariableNode, MapLookupNode, UnaryNode, BinaryNode,
                    LogicalNode, TernaryNode, FunctionCallNode, MethodCallNode {
        Object eval(Map<String, Object> vars);
    }

    private record LiteralNode(Object value) implements ExprNode {
        @Override
        public Object eval(Map<String, Object> vars) {
            return value;
        }
    }

    private record VariableNode(String name) implements ExprNode {
        @Override
        public Object eval(Map<String, Object> vars) {
            return vars.get(name);
        }
    }

    private record MapLookupNode(String mapName, String key) implements ExprNode {
        @Override
        public Object eval(Map<String, Object> vars) {
            Object container = vars.get(mapName);
            if (container instanceof Map<?, ?> map) {
                return map.get(key);
            }
            return null;
        }
    }

    private record UnaryNode(TokenType op, ExprNode operand) implements ExprNode {
        @Override
        public Object eval(Map<String, Object> vars) {
            Object val = operand.eval(vars);
            if (val == null) {
                throw new MissingValueException();
            }
            return switch (op) {
                case BANG -> !toBoolean(val);
                case MINUS -> -requireNumber(val, "unary '-'");
                case PLUS -> requireNumber(val, "unary '+'");
                default -> throw AlertRuleException.invalidExpression("Unsupported unary operator: " + op);
            };
        }
    }

    private record LogicalNode(TokenType op, ExprNode left, ExprNode right) implements ExprNode {
        @Override
        public Object eval(Map<String, Object> vars) {
            boolean lhs = toBoolean(requireNonNull(left.eval(vars)));
            if (op == TokenType.AND) {
                if (!lhs) {
                    return Boolean.FALSE;
                }
                return toBoolean(requireNonNull(right.eval(vars)));
            }
            if (lhs) {
                return Boolean.TRUE;
            }
            return toBoolean(requireNonNull(right.eval(vars)));
        }
    }

    private record TernaryNode(ExprNode condition, ExprNode whenTrue, ExprNode whenFalse) implements ExprNode {
        @Override
        public Object eval(Map<String, Object> vars) {
            boolean cond = toBoolean(requireNonNull(condition.eval(vars)));
            return cond ? whenTrue.eval(vars) : whenFalse.eval(vars);
        }
    }

    private record BinaryNode(TokenType op, ExprNode left, ExprNode right) implements ExprNode {
        @Override
        public Object eval(Map<String, Object> vars) {
            Object a = left.eval(vars);
            Object b = right.eval(vars);

            if (op == TokenType.EQ) {
                return valuesEqual(a, b);
            }
            if (op == TokenType.NEQ) {
                return !valuesEqual(a, b);
            }

            if (a == null || b == null) {
                throw new MissingValueException();
            }

            return switch (op) {
                case LT -> compareRelational(a, b, TokenType.LT);
                case LTE -> compareRelational(a, b, TokenType.LTE);
                case GT -> compareRelational(a, b, TokenType.GT);
                case GTE -> compareRelational(a, b, TokenType.GTE);
                case PLUS -> (a instanceof String || b instanceof String)
                        ? a.toString() + b.toString()
                        : requireNumber(a, "+") + requireNumber(b, "+");
                case MINUS -> requireNumber(a, "-") - requireNumber(b, "-");
                case STAR -> requireNumber(a, "*") * requireNumber(b, "*");
                case SLASH -> requireNumber(a, "/") / requireNumber(b, "/");
                case PERCENT -> requireNumber(a, "%") % requireNumber(b, "%");
                default -> throw AlertRuleException.invalidExpression("Unsupported operator: " + op);
            };
        }
    }

    private record FunctionCallNode(String name, List<ExprNode> args) implements ExprNode {
        @Override
        public Object eval(Map<String, Object> vars) {
            return switch (name) {
                case "abs" -> MvelMathHelpers.abs(toNullableNumber(args.get(0).eval(vars), name));
                case "min" -> MvelMathHelpers.min(
                        toNullableNumber(args.get(0).eval(vars), name),
                        toNullableNumber(args.get(1).eval(vars), name));
                case "max" -> MvelMathHelpers.max(
                        toNullableNumber(args.get(0).eval(vars), name),
                        toNullableNumber(args.get(1).eval(vars), name));
                case "round" -> MvelMathHelpers.round(toNullableNumber(args.get(0).eval(vars), name));
                case "floor" -> MvelMathHelpers.floor(toNullableNumber(args.get(0).eval(vars), name));
                case "ceil" -> MvelMathHelpers.ceil(toNullableNumber(args.get(0).eval(vars), name));
                case "sqrt" -> MvelMathHelpers.sqrt(toNullableNumber(args.get(0).eval(vars), name));
                case "pow" -> MvelMathHelpers.pow(
                        toNullableNumber(args.get(0).eval(vars), name),
                        toNullableNumber(args.get(1).eval(vars), name));
                case "avg" -> {
                    Number[] nums = new Number[args.size()];
                    for (int i = 0; i < args.size(); i++) {
                        nums[i] = toNullableNumber(args.get(i).eval(vars), name);
                    }
                    yield MvelMathHelpers.avg(nums);
                }
                case "coalesce" -> MvelMathHelpers.coalesce(
                        args.get(0).eval(vars),
                        args.get(1).eval(vars));
                default -> throw AlertRuleException.unsafeExpression("Unsupported function: " + name);
            };
        }
    }

    private record MethodCallNode(ExprNode target, String method, List<ExprNode> args) implements ExprNode {
        @Override
        public Object eval(Map<String, Object> vars) {
            Object receiver = target.eval(vars);
            if (receiver == null) {
                throw new MissingValueException();
            }
            if ("toString".equals(method)) {
                return receiver.toString();
            }
            if (!(receiver instanceof String str)) {
                throw AlertRuleException.invalidExpression(
                        "Method '." + method + "()' requires a String target, got " + receiver.getClass().getSimpleName());
            }
            return switch (method) {
                case "contains" -> str.contains(requireStringArg(args.get(0).eval(vars), method));
                case "startsWith" -> str.startsWith(requireStringArg(args.get(0).eval(vars), method));
                case "endsWith" -> str.endsWith(requireStringArg(args.get(0).eval(vars), method));
                case "toLowerCase" -> str.toLowerCase(Locale.ROOT);
                case "toUpperCase" -> str.toUpperCase(Locale.ROOT);
                case "trim" -> str.trim();
                case "length" -> str.length();
                case "isEmpty" -> str.isEmpty();
                default -> throw AlertRuleException.unsafeExpression("Unsupported method: " + method);
            };
        }
    }

    // ---- Evaluation helpers ----

    private static Object requireNonNull(Object value) {
        if (value == null) {
            throw new MissingValueException();
        }
        return value;
    }

    private static boolean toBoolean(Object value) {
        if (value instanceof Boolean b) {
            return b;
        }
        if (value instanceof Number n) {
            return n.doubleValue() != 0.0;
        }
        throw AlertRuleException.invalidExpression(
                "Expected boolean value in expression, got " + value.getClass().getSimpleName());
    }

    private static double requireNumber(Object value, String context) {
        if (value instanceof Number n) {
            return n.doubleValue();
        }
        throw AlertRuleException.invalidExpression(
                "Numeric value required for " + context + ", got " + value.getClass().getSimpleName());
    }

    private static Number toNullableNumber(Object value, String fn) {
        if (value == null) {
            return null;
        }
        if (value instanceof Number n) {
            return n;
        }
        throw AlertRuleException.invalidExpression(
                "Numeric argument required for '" + fn + "()', got " + value.getClass().getSimpleName());
    }

    private static String requireStringArg(Object value, String method) {
        if (value == null) {
            throw new MissingValueException();
        }
        return value.toString();
    }

    private static boolean valuesEqual(Object a, Object b) {
        if (a == b) {
            return true;
        }
        if (a == null || b == null) {
            return false;
        }
        if (a instanceof Number na && b instanceof Number nb) {
            return na.doubleValue() == nb.doubleValue();
        }
        return Objects.equals(a, b);
    }

    private static boolean compareRelational(Object a, Object b, TokenType op) {
        if (a instanceof Number na && b instanceof Number nb) {
            double da = na.doubleValue();
            double db = nb.doubleValue();
            return switch (op) {
                case LT -> da < db;
                case LTE -> da <= db;
                case GT -> da > db;
                case GTE -> da >= db;
                default -> throw AlertRuleException.invalidExpression("Unsupported operator: " + op);
            };
        }
        if (a instanceof String sa && b instanceof String sb) {
            int cmp = sa.compareTo(sb);
            return switch (op) {
                case LT -> cmp < 0;
                case LTE -> cmp <= 0;
                case GT -> cmp > 0;
                case GTE -> cmp >= 0;
                default -> throw AlertRuleException.invalidExpression("Unsupported operator: " + op);
            };
        }
        throw AlertRuleException.invalidExpression(
                "Cannot compare " + a.getClass().getSimpleName() + " with " + b.getClass().getSimpleName());
    }
}
