import json
from collections import defaultdict
from decimal import Decimal


# Edible add-ons linked to Point SKUs 0001, 0002 and 0003.
# Quantities in grams, verified against the active Point recipes.
_RECIPES = {
    ("0001", "fresa"): {"017": "400", "01GP13": "30"},
    ("0002", "fresa"): {"017": "250", "01GP13": "25"},
    ("0003", "fresa"): {"017": "60", "01GP13": "3.75"},
    ("0001", "guayaba"): {"026": "1600"},
    ("0002", "guayaba"): {"026": "800"},
    ("0003", "guayaba"): {"026": "200"},
    ("0001", "galleta-cajeta"): {"0317": "360", "01GP13": "30"},
    ("0002", "galleta-cajeta"): {"0317": "300", "01GP13": "14.981"},
    ("0003", "galleta-cajeta"): {"0317": "45", "01GP13": "3.75"},
}


def required_pay_flavor_kilograms(raw: str) -> dict[str, Decimal]:
    if len(raw) > 1024:
        raise ValueError("Solicitud de sabores demasiado grande.")
    items = json.loads(raw)
    if not isinstance(items, list) or not 1 <= len(items) <= len(_RECIPES):
        raise ValueError("Solicitud de sabores inválida.")

    required: dict[str, Decimal] = defaultdict(Decimal)
    for item in items:
        if not isinstance(item, list) or len(item) != 3:
            raise ValueError("Línea de sabor inválida.")
        product_code, flavor, quantity = item
        if not isinstance(product_code, str) or not isinstance(flavor, str) or type(quantity) is not int or not 1 <= quantity <= 999:
            raise ValueError("Producto, sabor o cantidad inválidos.")
        ingredients = _RECIPES.get((product_code, flavor))
        if ingredients is None:
            raise ValueError("La presentación o el sabor no tienen receta verificada.")
        for code, grams in ingredients.items():
            required[code] += Decimal(grams) * quantity / 1000
    return dict(required)
