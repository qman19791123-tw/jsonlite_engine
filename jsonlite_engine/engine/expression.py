"""受限数学表达式：安全 AST 求值，数值默认使用 Decimal。

只允许算术、括号、变量名和少量函数，不执行属性访问、下标、导入或任意调用。
"""

from __future__ import annotations

import ast
import datetime as _datetime
from decimal import Decimal, InvalidOperation
from typing import Any

from .errors import ValidationError


class ExpressionError(ValidationError):
    pass


_ALLOWED_FUNCTIONS = {
    "abs": abs,
    "min": min,
    "max": max,
    "sum": sum,
    "round": round,
}


def _number(value: Any) -> Decimal:
    if isinstance(value, bool):
        raise ExpressionError("布尔值不能参与数学运算")
    try:
        return Decimal(str(value))
    except (InvalidOperation, ValueError) as error:
        raise ExpressionError(f"不是有效数字：{value!r}") from error


def _is_date(value: Any) -> bool:
    return isinstance(value, (_datetime.date, _datetime.datetime))


def _add(left: Any, right: Any) -> Any:
    if _is_date(left) and not _is_date(right):
        return left + _datetime.timedelta(days=float(_number(right)))
    if _is_date(right) and not _is_date(left):
        return right + _datetime.timedelta(days=float(_number(left)))
    if _is_date(left) or _is_date(right):
        raise ExpressionError("日期不能直接相加")
    return _number(left) + _number(right)


def _sub(left: Any, right: Any) -> Any:
    if _is_date(left) and _is_date(right):
        return (
            _number((left - right).total_seconds() / 86400)
            if isinstance(left, _datetime.datetime)
            else _number((left - right).days)
        )
    if _is_date(left) and not _is_date(right):
        return left - _datetime.timedelta(days=float(_number(right)))
    if _is_date(right):
        raise ExpressionError("日期不能作为减数参与标量减法")
    return _number(left) - _number(right)


def _eval(node: ast.AST, document: dict) -> Any:
    if isinstance(node, ast.Expression):
        return _eval(node.body, document)
    if isinstance(node, ast.Constant):
        if isinstance(node.value, bool):
            return node.value
        if isinstance(node.value, (int, float)):
            return Decimal(str(node.value))
        if isinstance(node.value, str):
            return node.value
        raise ExpressionError("不支持的常量")
    if isinstance(node, ast.Name):
        if node.id not in document:
            raise ExpressionError(f"字段不存在：{node.id}")
        return document[node.id]
    if isinstance(node, ast.UnaryOp):
        value = _eval(node.operand, document)
        if isinstance(node.op, ast.USub):
            return -_number(value)
        if isinstance(node.op, ast.UAdd):
            return _number(value)
        raise ExpressionError("不支持的一元运算")
    if isinstance(node, ast.BinOp):
        left = _eval(node.left, document)
        right = _eval(node.right, document)
        if isinstance(node.op, ast.Add):
            return _add(left, right)
        if isinstance(node.op, ast.Sub):
            return _sub(left, right)
        if isinstance(node.op, ast.Mult):
            return _number(left) * _number(right)
        if isinstance(node.op, ast.Div):
            return _number(left) / _number(right)
        if isinstance(node.op, ast.FloorDiv):
            return _number(left) // _number(right)
        if isinstance(node.op, ast.Mod):
            return _number(left) % _number(right)
        if isinstance(node.op, ast.Pow):
            return _number(left) ** _number(right)
        raise ExpressionError("不支持的运算符")
    if isinstance(node, ast.Call):
        if not isinstance(node.func, ast.Name) or node.func.id not in _ALLOWED_FUNCTIONS:
            raise ExpressionError("只允许 abs/min/max/sum/round")
        args = [_eval(arg, document) for arg in node.args]
        if node.keywords:
            raise ExpressionError("函数不支持关键字参数")
        if node.func.id == "round" and len(args) == 2:
            args[1] = int(args[1])
        return _ALLOWED_FUNCTIONS[node.func.id](*args)
    raise ExpressionError(f"不支持的表达式节点：{type(node).__name__}")


def evaluate(expression: str, document: dict) -> Any:
    expression = str(expression or "").strip()
    if not expression:
        raise ExpressionError("表达式不能为空")
    try:
        tree = ast.parse(expression, mode="eval")
    except SyntaxError as error:
        raise ExpressionError(f"表达式语法错误：{error}") from error
    return _eval(tree, document)
