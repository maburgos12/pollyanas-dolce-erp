import re
import unicodedata


def limpiar_pie_referencia(referencia):
    cleaned = str(referencia or '').strip()

    if '|' not in cleaned:
        return cleaned

    if cleaned.count('|') != 1:
        return cleaned

    prefijo, sufijo = cleaned.split('|')
    prefijo_stripped = prefijo.strip()

    if not re.fullmatch(r'[0-9]{7}(?:[0-9]{3})?', prefijo_stripped):
        return cleaned

    sufijo_normalized = sufijo.strip().upper()
    sufijo_normalized = ''.join(
        c for c in unicodedata.normalize('NFKD', sufijo_normalized)
        if not unicodedata.combining(c)
    )
    sufijo_normalized = re.sub(r'\s+', ' ', sufijo_normalized)

    allowed_suffixes = [
        'NO. REF. /',
        'FM BANCO DEL BAJIO, S.A., INSTITUCION DE BANCA MULTIPLE RECIBE LAS CONSULTAS, RECLAMACIONES O ACLARACIONES EN',
        'DA BANCO DEL BAJIO, S.A., INSTITUCION DE BANCA MULTIPLE RECIBE LAS CONSULTAS, RECLAMACIONES O ACLARACIONES EN',
        'FE BANCO DEL BAJIO, S.A., INSTITUCION DE BANCA MULTIPLE RECIBE LAS CONSULTAS, RECLAMACIONES O ACLARACIONES EN',
        'FE: BANCO DEL BAJIO, S.A., INSTITUCION DE BANCA MULTIPLE RECIBE LAS CONSULTAS, RECLAMACIONES O ACLARACIONES EN',
    ]

    if sufijo_normalized not in allowed_suffixes:
        return cleaned

    return prefijo_stripped
