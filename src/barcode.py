"""One form for every barcode, so the export, the API and USDA can be joined.

The same product can be written 0032894010308 (13 digits, the export),
32894010308 (leading zeros dropped) or 032894010308 (a 12-digit UPC, USDA).
Barcodes stay text, never numbers. The normal form:

- spaces removed; a barcode that is not all digits is kept as written;
- leading zeros removed, then padded back to 13 digits (EAN-13 width);
- a longer code (a 14-digit GTIN without leading zeros) is kept as is;
- an empty value, or one made only of zeros, becomes None.
"""


def normalize_barcode(value):
    if value is None:
        return None
    text = str(value).strip().replace(" ", "")
    if text.endswith(".0") and text[:-2].isdigit():   # a barcode once read as a number
        text = text[:-2]
    if not text:
        return None
    if not text.isdigit():
        return text
    digits = text.lstrip("0")
    return digits.zfill(13) if digits else None
