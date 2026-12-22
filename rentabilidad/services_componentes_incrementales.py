"""Tratamiento autorizado de material vendido, independiente del costo total de receta."""
from calendar import monthrange
from datetime import date
from decimal import Decimal, InvalidOperation

from pos_bridge.models import PointProduct
from recetas.models import RecetaAgrupacionAddon


PERIOD = date(2026, 10, 1)
METADATA_KEY = "monthly_sold_material_treatments"
CONTRACT = "DG_TOPPING_LABELS_OCT2026_V1"
UNIT_COST = Decimal("1.004099")
COMPONENTS = (
    {"insumo_id": 98, "quantity": "1", "unit": "PZA", "monthly_unit_cost": "0.435795",
     "source_rows": [11095, 12253, 12616, 12575]},
    {"insumo_id": 99, "quantity": "1", "unit": "PZA", "monthly_unit_cost": "0.568304",
     "source_rows": [11235, 11572, 11890, 12256, 12617, 12578, 12840, 12900]},
)


def _decimal(value):
    if not isinstance(value, str):
        return None
    try:
        number = Decimal(value)
    except InvalidOperation:
        return None
    return number if number.is_finite() else None


def valid_treatment(treatment):
    """Fail closed on unreviewed scope, identity, quantities or component costs."""
    if not isinstance(treatment, dict):
        return False
    expected = {
        "contract": CONTRACT, "scope": "RENTABILIDAD_SOLD_MATERIAL",
        "period": PERIOD.isoformat(), "rule_id": 26, "product_id": 186,
        "external_id": "961", "sku": "1254", "name": "TOPPING ZANAHORIA C",
        "recipe_id": 516, "base_recipe_id": 55, "unit": "PZA",
        "sale_rows": 123, "rounding": "PER_BRANCH_2DP",
    }
    if any(treatment.get(key) != value for key, value in expected.items()):
        return False
    authorization = treatment.get("authorization")
    if not isinstance(authorization, str) or not authorization.strip():
        return False
    if _decimal(treatment.get("unit_cost")) != UNIT_COST or _decimal(treatment.get("sold_quantity")) != 167:
        return False
    if treatment.get("components") != list(COMPONENTS):
        return False
    return treatment.get("absorbed_components") == [
        {"insumo_id": 384, "quantity": "20", "unit": "GR", "base_recipe_id": 55},
    ]


def _october_labels(product_ids, period):
    if period != PERIOD or 186 not in product_ids:
        return {}
    rule = RecetaAgrupacionAddon.objects.filter(
        pk=26, activo=True, status="APPROVED", base_receta_id=55, addon_receta_id=516,
        addon_codigo_point="1254", addon_receta__codigo_point="1254",
    ).first()
    metadata = rule.metadata if rule and isinstance(rule.metadata, dict) else {}
    treatments = metadata.get(METADATA_KEY)
    treatment = treatments.get(period.isoformat()) if isinstance(treatments, dict) else None
    if not valid_treatment(treatment):
        return {}
    if not PointProduct.objects.filter(pk=186, external_id="961", sku="1254").exists():
        return {}
    return {186: {
        "cost": UNIT_COST, "period": period, "through": date(2026, 10, 31),
        "treatment": "INCREMENTAL_COMPONENTS", "authorized": True,
        "scope": "RENTABILIDAD_SOLD_MATERIAL", "rule_id": rule.pk,
        "source": CONTRACT, "authorization": treatment["authorization"],
        "components": treatment["components"], "absorbed_components": treatment["absorbed_components"],
    }}



FRESA_CONTRACT = "FRESA_REBANADA_2026_V1"
FRESA_ITEMS = {
    275: (35, "929", "SANFRESAR", 489, 115, {78: (Decimal("20"), "g")}, (419, 421), 6),
    270: (1, "836", "03SPFREB", 119, 110,
          {78: (Decimal("60"), "g"), 553: (Decimal("3.75"), "g"), 13: (Decimal("20"), "ml")},
          (419, 421, 423), 4),
}


def _fresa_unit_cost(treatment, expected, recipe_components, packaging):
    if not isinstance(treatment, dict) or any(treatment.get(k) != v for k, v in expected.items()):
        return None
    authorization = treatment.get("authorization")
    base_source = treatment.get("base_cost_source_id")
    if not isinstance(authorization, str) or not authorization.strip() or type(base_source) is not int or base_source <= 0:
        return None
    expected_packages = [{"insumo_id": insumo, "quantity": "1", "unit": "PZA"} for insumo in packaging]
    if treatment.get("excluded_packaging") != expected_packages:
        return None
    components = treatment.get("components")
    if not isinstance(components, list) or len(components) != len(recipe_components):
        return None
    seen = set()
    total = Decimal(0)
    for component in components:
        if not isinstance(component, dict) or type(component.get("insumo_id")) is not int:
            return None
        insumo = component["insumo_id"]
        quantity = _decimal(component.get("quantity"))
        value = _decimal(component.get("monthly_unit_cost"))
        sources = component.get("source_rows")
        if (insumo in seen or recipe_components.get(insumo) != (quantity, component.get("unit"))
                or value is None or not 0 < value < 10000 or not isinstance(sources, list)
                or not sources or any(type(source) is not int or source <= 0 for source in sources)
                or len(set(sources)) != len(sources)):
            return None
        seen.add(insumo)
        total += quantity * value
    cost = total.quantize(Decimal("0.000001"))
    return cost if cost == _decimal(treatment.get("unit_cost")) else None


def _fresa_rebanada(product_ids, period):
    if period.year != 2026 or period.day != 1 or period.month > 6:
        return {}
    from reportes.models import RecetaCostoHistoricoMensual

    through = period.replace(day=monthrange(period.year, period.month)[1])
    result = {}
    for product_id in product_ids & FRESA_ITEMS.keys():
        rule_id, native_id, sku, recipe_id, base_id, components, packaging, last_month = FRESA_ITEMS[product_id]
        if period.month > last_month:
            continue
        rule = RecetaAgrupacionAddon.objects.filter(
            pk=rule_id, activo=True, status="APPROVED", base_receta_id=base_id,
            addon_receta_id=recipe_id, addon_codigo_point=sku, addon_receta__codigo_point=sku,
        ).first()
        metadata = rule.metadata if rule and isinstance(rule.metadata, dict) else {}
        treatments = metadata.get(METADATA_KEY)
        treatment = treatments.get(period.isoformat()) if isinstance(treatments, dict) else None
        expected = {
            "contract": FRESA_CONTRACT, "scope": "RENTABILIDAD_SOLD_MATERIAL",
            "period": period.isoformat(), "rule_id": rule_id, "product_id": product_id,
            "sku": sku, "recipe_id": recipe_id, "base_recipe_id": base_id, "unit": "PZA",
            "packaging_treatment": "BASE_ACREDITADA" if recipe_id == 489 else "EXCLUIDO_DE_ESTE_LOTE_VALIDAR_COBERTURA",
        }
        cost = _fresa_unit_cost(treatment, expected, components, packaging)
        if not cost or not PointProduct.objects.filter(pk=product_id, external_id=native_id, sku=sku).exists():
            continue
        if not RecetaCostoHistoricoMensual.objects.filter(
            pk=treatment["base_cost_source_id"], periodo=period, receta_id=base_id,
            coverage_pct=100, costo_total__gt=0,
        ).exists():
            continue
        result[product_id] = {
            "cost": cost, "period": period, "through": through,
            "treatment": "INCREMENTAL_COMPONENTS", "authorized": True,
            "scope": "RENTABILIDAD_SOLD_MATERIAL", "rule_id": rule_id,
            "source": FRESA_CONTRACT, "authorization": treatment["authorization"],
            "sku": sku, "recipe_id": recipe_id, "zero_net_only": True,
            "components": treatment["components"], "excluded_packaging": treatment["excluded_packaging"],
            "packaging_treatment": treatment["packaging_treatment"],
        }
    return result


def sold_material_treatments(product_ids, period):
    return _october_labels(product_ids, period) | _fresa_rebanada(set(product_ids), period)
