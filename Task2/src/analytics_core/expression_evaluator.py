from __future__ import annotations
import ast
from typing import Any, Dict, Callable

_PERMITTED_FUNCTIONS: Dict[str, Callable[..., Any]] = {
    "float": float,
    "int": int,
    "str": str,
    "len": len,
}

class ExpressionEvaluator:
    def __init__(self, expr: str):
        self.expr = expr
        self._tree = ast.parse(expr, mode="eval")
        self._validate(self._tree)

    def _validate(self, node: ast.AST):
        allowed_nodes = (
            ast.Expression, ast.BoolOp, ast.BinOp, ast.UnaryOp, ast.Compare,
            ast.Name, ast.Load, ast.Constant, ast.Call, ast.And, ast.Or,
            ast.Not, ast.Eq, ast.NotEq, ast.Lt, ast.LtE, ast.Gt, ast.GtE,
            ast.Add, ast.Sub, ast.Mult, ast.Div, ast.Mod, ast.USub,
            ast.Subscript, ast.Slice, ast.Index
        )
        for child in ast.walk(node):
            if isinstance(child, ast.Call):
                if not isinstance(child.func, ast.Name) or child.func.id not in _PERMITTED_FUNCTIONS:
                    raise ValueError(f"Function {getattr(child.func, 'id', None)} not allowed")
            elif not isinstance(child, allowed_nodes):
                raise ValueError(f"Disallowed expression element: {type(child).__name__}")

    def eval(self, row: Dict[str, Any]) -> Any:
        return self._eval_node(self._tree.body, row)

    def _eval_node(self, node: ast.AST, row: Dict[str, Any]) -> Any:
        if isinstance(node, ast.Constant):
            return node.value

        if isinstance(node, ast.Name):
            return row.get(node.id)

        if isinstance(node, ast.BinOp):
            left = self._eval_node(node.left, row)
            right = self._eval_node(node.right, row)
            if isinstance(node.op, ast.Add):
                return left + right
            if isinstance(node.op, ast.Sub):
                return left - right
            if isinstance(node.op, ast.Mult):
                return left * right
            if isinstance(node.op, ast.Div):
                return left / right
            if isinstance(node.op, ast.Mod):
                return left % right
            raise ValueError("Unsupported binary operator")

        if isinstance(node, ast.UnaryOp):
            operand = self._eval_node(node.operand, row)
            if isinstance(node.op, ast.USub):
                return -operand
            if isinstance(node.op, ast.Not):
                return not operand
            raise ValueError("Unsupported unary operator")

        if isinstance(node, ast.BoolOp):
            values = [self._eval_node(v, row) for v in node.values]
            if isinstance(node.op, ast.And):
                result = True
                for v in values:
                    result = result and bool(v)
                    if not result:
                        break
                return result
            if isinstance(node.op, ast.Or):
                result = False
                for v in values:
                    result = result or bool(v)
                    if result:
                        break
                return result
            raise ValueError("Unsupported bool operator")

        if isinstance(node, ast.Compare):
            left = self._eval_node(node.left, row)
            for op, comparator in zip(node.ops, node.comparators):
                right = self._eval_node(comparator, row)
                left_val, right_val = self._coerce(left, right)
                if isinstance(op, ast.Eq) and not (left_val == right_val):
                    return False
                if isinstance(op, ast.NotEq) and not (left_val != right_val):
                    return False
                if isinstance(op, ast.Lt) and not (left_val < right_val):
                    return False
                if isinstance(op, ast.LtE) and not (left_val <= right_val):
                    return False
                if isinstance(op, ast.Gt) and not (left_val > right_val):
                    return False
                if isinstance(op, ast.GtE) and not (left_val >= right_val):
                    return False
                left = right
            return True

        if isinstance(node, ast.Call):
            func_name = node.func.id
            func = _PERMITTED_FUNCTIONS[func_name]
            args = [self._eval_node(a, row) for a in node.args]
            return func(*args)

        if isinstance(node, ast.Subscript):
            value = self._eval_node(node.value, row)
            if isinstance(node.slice, ast.Slice):
                lower = self._eval_node(node.slice.lower, row) if node.slice.lower else None
                upper = self._eval_node(node.slice.upper, row) if node.slice.upper else None
                step = self._eval_node(node.slice.step, row) if node.slice.step else None
                return value[lower:upper:step]
            else:
                index = self._eval_node(node.slice, row)
                return value[index]

        raise ValueError(f"Unsupported expression node: {type(node).__name__}")

    @staticmethod
    def _coerce(left: Any, right: Any) -> tuple[Any, Any]:
        if isinstance(left, (int, float)) and isinstance(right, (int, float)):
            return left, right

        def try_float(x):
            try:
                return float(x)
            except Exception:
                return x

        l2, r2 = try_float(left), try_float(right)
        if isinstance(l2, float) and isinstance(r2, float):
            return l2, r2
        return left, right
