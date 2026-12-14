import json

from django.contrib import messages
from django.contrib.auth import get_user_model
from django.contrib.auth.decorators import login_required
from django.http import JsonResponse
from django.shortcuts import get_object_or_404, redirect, render
from django.db import transaction
from django.views.decorators.http import require_http_methods
from django.views.decorators.cache import never_cache
from django.views.decorators.http import require_POST

from core.branch_catalog import display_branch_name
from core.access import can_manage_rrhh, can_view_rrhh
from core.models import Sucursal, UserProfile
from rrhh.models import Empleado
from rrhh.services_catalogos import etiquetas_puestos, funciones_operativas_catalogo, puesto_presentacion


@login_required
@never_cache
@require_http_methods(["GET", "POST"])
def usuario_inventarios(request, user_id):
    from django.core.exceptions import PermissionDenied
    from core.audit import log_event
    from inventario.models_conteos import AccesoConteoSucursal
    from .forms_conteos_access import SucursalesInventarioForm

    if not can_manage_rrhh(request.user):
        raise PermissionDenied
    User = get_user_model()
    with transaction.atomic():
        # Serializa modificaciones de las coberturas de esta misma persona.
        target = get_object_or_404(User.objects.select_for_update(), pk=user_id, is_active=True)
        principal_id = UserProfile.objects.filter(user=target).values_list("sucursal_id", flat=True).first()
        grants = AccesoConteoSucursal.objects.filter(user=target)
        selected = list(grants.filter(activo=True, capturar=True).exclude(sucursal_id=principal_id)
                        .values_list("sucursal_id", flat=True))
        form = SucursalesInventarioForm(
            request.POST if request.method == "POST" else None,
            principal_id=principal_id, initial={"comodin": bool(selected), "sucursales": selected},
        )
        if request.method == "POST" and form.is_valid():
            before = list(grants.values("sucursal_id", "activo", "capturar", "revisar"))
            chosen = set(form.cleaned_data["sucursales"].values_list("pk", flat=True)) if form.cleaned_data["comodin"] else set()
            for grant in grants.select_for_update():
                if grant.sucursal_id not in chosen and grant.capturar:
                    grant.capturar = False
                    # Conserva permisos de revisión previos, independientes de captura.
                    grant.activo = grant.activo and grant.revisar
                    grant.save(update_fields=["capturar", "activo"])
            for branch_id in sorted(chosen):
                AccesoConteoSucursal.objects.update_or_create(
                    user=target, sucursal_id=branch_id, defaults={"activo": True, "capturar": True},
                )
            log_event(request.user, "UPDATE", "inventario.AccesoConteoSucursal", str(target.pk), {
                "source": "rrhh.usuario_inventarios", "username": target.username,
                "before": before,
                "after": list(grants.values("sucursal_id", "activo", "capturar", "revisar")),
            })
            if request.headers.get("X-Requested-With") == "XMLHttpRequest" or "application/json" in request.headers.get("Accept", ""):
                return JsonResponse({"ok": True, "toast": {"type": "success", "message": "Sucursales de inventario guardadas."}})
            messages.success(request, "Sucursales de inventario guardadas.")
            return redirect(request.path + "#inventario-access-form")
    if request.method == "POST" and (request.headers.get("X-Requested-With") == "XMLHttpRequest" or "application/json" in request.headers.get("Accept", "")):
        return JsonResponse({"ok": False, "toast": {"type": "error", "message": " ".join(str(error) for errors in form.errors.values() for error in errors), "persistent": True}}, status=400)
    return render(request, "rrhh/usuario_inventarios.html", {
        "target_user": target, "principal": Sucursal.objects.filter(pk=principal_id).first(),
        "form": form,
    }, status=400 if request.method == "POST" else 200)


@login_required
def asignacion_sucursal_view(request):
    return render(request, "rrhh/asignacion_sucursal.html")


@login_required
def asignacion_sucursales_api(request):
    rows = list(
        Sucursal.objects.filter(activa=True)
        .exclude(codigo__in=["CEDIS", "DEVOLUCIONES", "ALMACEN"])
        .order_by("nombre")
        .values("id", "nombre", "activa")
    )
    for row in rows:
        row["valor"] = row["nombre"]
        row["nombre"] = display_branch_name(row["nombre"])
    return JsonResponse({"count": len(rows), "results": rows})


@login_required
def asignacion_produccion_api(request):
    if not can_view_rrhh(request.user):
        from django.core.exceptions import PermissionDenied
        raise PermissionDenied

    areas = [
        {"id": funcion.codigo, "nombre": funcion.etiqueta, "puesto_operativo": funcion.puesto_operativo}
        for funcion in funciones_operativas_catalogo()
        if funcion.departamento_actual == Empleado.DEP_PRODUCCION
    ]
    from bonos_produccion.empleados import empleados_elegibles_bonos_produccion
    elegibles_ids = set(empleados_elegibles_bonos_produccion().values_list("id", flat=True))
    puestos_catalogo = etiquetas_puestos()
    empleados = [
        {
            "id": empleado.id,
            "codigo": empleado.codigo,
            "nombre": empleado.nombre,
            "area": empleado.area,
            "puesto_operativo": empleado.puesto_operativo,
            "puesto_presentacion": puesto_presentacion(empleado, puestos_catalogo),
            "sucursal": empleado.sucursal_display,
            "participa_bonos_produccion": empleado.id in elegibles_ids,
        }
        for empleado in Empleado.objects.filter(
            activo=True,
            departamento=Empleado.DEP_PRODUCCION,
            nivel_organizacional=Empleado.NIVEL_COLABORADOR,
        )
        .select_related("sucursal_ref").order_by("nombre", "id")
    ]
    return JsonResponse({"areas": areas, "empleados": empleados})


@login_required
def usuarios_sucursal_view(request):
    if not can_manage_rrhh(request.user):
        from django.core.exceptions import PermissionDenied
        raise PermissionDenied
    User = get_user_model()
    usuarios = (
        User.objects.filter(is_active=True)
        .select_related("userprofile__sucursal")
        .order_by("first_name", "last_name", "username")
    )
    sucursales = Sucursal.objects.filter(activa=True).order_by("nombre")
    return render(request, "rrhh/usuarios_sucursal.html", {
        "usuarios": usuarios,
        "sucursales": sucursales,
    })


@login_required
@require_POST
def usuarios_sucursal_update(request):
    if not can_manage_rrhh(request.user):
        return JsonResponse({"error": "Sin permiso"}, status=403)
    try:
        body = json.loads(request.body)
        user_id = int(body["user_id"])
        sucursal_id = body.get("sucursal_id") or None
        if sucursal_id:
            sucursal_id = int(sucursal_id)
    except (KeyError, ValueError, TypeError):
        return JsonResponse({"error": "Datos inválidos"}, status=400)

    User = get_user_model()
    user = User.objects.filter(pk=user_id, is_active=True).first()
    if not user:
        return JsonResponse({"error": "Usuario no encontrado"}, status=404)

    profile, _ = UserProfile.objects.get_or_create(user=user)
    if sucursal_id:
        sucursal = Sucursal.objects.filter(pk=sucursal_id, activa=True).first()
        if not sucursal:
            return JsonResponse({"error": "Sucursal no válida"}, status=400)
        profile.sucursal = sucursal
    else:
        profile.sucursal = None
    profile.save(update_fields=["sucursal"])

    nombre_sucursal = profile.sucursal.nombre if profile.sucursal else "Sin sucursal"
    return JsonResponse({
        "ok": True,
        "user_id": user_id,
        "sucursal_id": profile.sucursal_id,
        "sucursal_nombre": nombre_sucursal,
    })
