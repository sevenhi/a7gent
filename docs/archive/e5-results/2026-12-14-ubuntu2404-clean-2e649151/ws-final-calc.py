def add(a, b):
    return a + b

def sub(a, b):
    return a - b


def safe_div(a, b):
    """返回 a / b；当 b == 0（含 0.0、-0.0、Decimal 零）时返回 None。"""
    if b == 0:
        return None
    return a / b
