from django import forms

from core.models import sucursales_operativas
from core.branch_catalog import display_branch_name


class SucursalesInventarioForm(forms.Form):
    comodin = forms.BooleanField(required=False, label="Comodín de inventarios")
    sucursales = forms.ModelMultipleChoiceField(
        queryset=sucursales_operativas(), required=False,
        widget=forms.CheckboxSelectMultiple, label="Sucursales adicionales autorizadas",
    )

    def __init__(self, *args, principal_id=None, **kwargs):
        super().__init__(*args, **kwargs)
        self.fields["sucursales"].queryset = sucursales_operativas().exclude(pk=principal_id)
        self.fields["sucursales"].label_from_instance = lambda branch: display_branch_name(branch.nombre)

    def clean(self):
        data = super().clean()
        if data.get("comodin") and not data.get("sucursales"):
            self.add_error("sucursales", "Selecciona al menos una sucursal adicional para el comodín.")
        return data
