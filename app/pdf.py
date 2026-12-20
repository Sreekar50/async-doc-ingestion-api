from pypdf import PdfReader

from .errors import PermanentError

MAX_CHARS = 50_000


def extract_text(path):
    try:
        reader = PdfReader(path)
        if reader.is_encrypted:
            raise PermanentError("encrypted PDF")
        parts = []
        total = 0
        for page in reader.pages:
            text = page.extract_text() or ""
            parts.append(text)
            total += len(text)
            if total >= MAX_CHARS:
                break
    except PermanentError:
        raise
    except Exception as exc:
        raise PermanentError(f"unreadable PDF: {exc}") from exc
    text = "\n".join(parts)[:MAX_CHARS]
    if not text.strip():
        raise PermanentError("no extractable text (scanned PDF?)")
    return text
