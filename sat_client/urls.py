from django.urls import path

from sat_client import views, views_historial

app_name = "sat_client"

urlpatterns = [
    path('historial/', views_historial.historial_fiscal, name='historial_fiscal'),
    path('historial/documentos/<int:documento_id>/', views_historial.documento_fiscal, name='documento_fiscal'),
    path("", views.panel_fiscal, name="panel_fiscal"),
]
