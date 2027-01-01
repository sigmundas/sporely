"""Review and resolve Sporely Cloud sync conflicts."""
from __future__ import annotations

import json
import base64
import difflib
from datetime import datetime
import html
from pathlib import Path
import re
import tempfile
import time

from PySide6.QtCore import QBuffer, QByteArray, QCoreApplication, QEvent, QIODevice, QRectF, QSize, Qt, QThread, Signal
from PySide6.QtGui import QAction, QImageReader, QPainter, QPainterPath, QPalette, QPixmap
from PySide6.QtSvg import QSvgRenderer
from PySide6.QtWidgets import (
    QButtonGroup,
    QDialog,
    QFrame,
    QHBoxLayout,
    QLabel,
    QMenu,
    QPushButton,
    QRadioButton,
    QScrollArea,
    QSizePolicy,
    QVBoxLayout,
    QWidget,
)

from utils.cloud_sync import (
    CloudSyncError,
    SporelyCloudClient,
    SporelyReadOnlyCloudClient,
    _resolve_existing_local_image_asset_path,
    apply_resolution,
    get_conflict_detail,
)
from database.schema import get_app_settings


#: Previews are kept at this size: a large field photo on a high-density screen.
_PREVIEW_SIZE = QSize(960, 600)


class ConflictPlanApplyWorker(QThread):
    """Apply one conflict's plan as a local rebase (R4): no network.

    The dialog owns exactly one instance while an Apply is in flight. On
    success the caller removes the conflict from the list (the ordinary
    sync after the dialog sends the choices); on failure (the observation
    changed since the comparison) the caller keeps the choices and shows
    the error inline. The worker never touches dialog UI directly.
    """

    succeeded = Signal(dict)                         # result dict from apply_resolution
    failed = Signal(str, object)                     # message, unused

    def __init__(self, *, local_id: int, cloud_id: str, plan: dict,
                 prepare_images_cb=None, parent=None):
        super().__init__(parent)
        self.setObjectName("Cloud conflict resolution (per-item)")
        self._local_id = int(local_id or 0)
        self._cloud_id = str(cloud_id or '').strip()
        self._plan = dict(plan or {})

    def run(self) -> None:
        try:
            if self.isInterruptionRequested():
                return
            result = apply_resolution(self._local_id, self._plan)
            if self.isInterruptionRequested():
                return
            self.succeeded.emit(dict(result or {}))
        except Exception as exc:
            self.failed.emit(str(exc), None)


def _format_compare_value(field: str, value) -> str:
    if value is None or value == '':
        return '—'
    if field in {'location_public', 'is_draft'}:
        return 'Yes' if bool(value) else 'No'
    if field in {'visibility', 'sharing_scope'}:
        return str(value).capitalize()
    if field in {'gps_latitude', 'gps_longitude'}:
        try:
            return f'{float(value):.7f}'
        except Exception:
            return str(value)
    if isinstance(value, dict) and value and not any(isinstance(v, (dict, list)) for v in value.values()):
        return ', '.join(f'{key}: {item}' for key, item in sorted(value.items()))
    if isinstance(value, (dict, list)):
        return json.dumps(value, ensure_ascii=False, sort_keys=True)
    return str(value)


#: The dependent unit of a taxon or point row (D0 §4.4, §5.3).
_DEPENDENT_UNIT_OF = {'identity': 'assessment', 'point': 'geography'}


def _is_bundle_leader(row: dict, rows: list[dict]) -> bool:
    return _bundle_leader_field(row, rows) == str(row.get('field') or '')


def _bundle_leader_field(row: dict, rows: list[dict]) -> str:
    """The field whose chooser decides ``row``'s bundle (itself when none)."""
    bundle = row.get('bundle')
    if not bundle:
        return str(row.get('field') or '')
    if bundle == 'location':
        # Latitude leads; a longitude-only difference leads with longitude.
        fields = {str(other.get('field') or '') for other in rows if other.get('bundle') == 'location'}
        return 'gps_latitude' if 'gps_latitude' in fields else 'gps_longitude'
    for other in rows:
        if other.get('bundle') == bundle and other.get('bundle_leader'):
            return str(other.get('field') or '')
    return str(row.get('field') or '')


def _join_present(texts) -> str:
    """A bundle's member values, without the empty ones (``—`` if none)."""
    present = [text for text in texts if text and text != '—']
    return ', '.join(present) or '—'


def _first_nonempty(*values) -> str:
    for value in values:
        text = str(value or '').strip()
        if text:
            return text
    return ''


def _observation_species(obs: dict | None) -> str:
    record = dict(obs or {})
    genus = str(record.get('genus') or '').strip()
    species = str(record.get('species') or '').strip()
    if genus and species:
        return f'{genus} {species}'
    return _first_nonempty(
        record.get('species_guess'),
        record.get('common_name'),
    ) or 'Unknown species'


def _split_observation_date_time(value) -> tuple[str, str]:
    text = str(value or '').strip()
    if not text:
        return '—', '—'
    normalized = text.replace('T', ' ').replace('Z', '+00:00')
    time_match = re.search(r'(\d{1,2}:\d{2})(?::\d{2})?', normalized)
    time_text = time_match.group(1) if time_match else '—'
    try:
        dt = datetime.fromisoformat(normalized)
        date_text = dt.strftime('%Y-%m-%d')
        return date_text, time_text
    except Exception:
        pass
    date_match = re.search(r'(\d{4}-\d{2}-\d{2})', normalized)
    date_text = date_match.group(1) if date_match else text
    return date_text, time_text


def _observation_common_name(obs: dict, species: str) -> str:
    """The common name of the identified ``species``. A title taken from the
    guess or from a common name has none: it can be another taxon's."""
    identified = f"{str(obs.get('genus') or '').strip()} {str(obs.get('species') or '').strip()}"
    return str(obs.get('common_name') or '').strip() if identified == species else ''


def _conflict_identity(detail: dict) -> dict:
    local_obs = dict(detail.get('local_observation') or {})
    remote_obs = dict(detail.get('remote_observation') or {})
    species = _first_nonempty(
        _observation_species(local_obs),
        _observation_species(remote_obs),
        detail.get('title'),
    ) or QCoreApplication.translate("CloudConflictDialog", "Observation")
    local_date, local_time = _split_observation_date_time(local_obs.get('date'))
    remote_date, remote_time = _split_observation_date_time(remote_obs.get('date'))
    date_text = local_date if local_date != '—' else remote_date
    time_text = local_time if local_time != '—' else remote_time
    location_text = _first_nonempty(local_obs.get('location'), remote_obs.get('location')) or '—'
    return {
        'species': species,
        'common_name': _first_nonempty(_observation_common_name(local_obs, species),
                                       _observation_common_name(remote_obs, species)),
        'date': date_text,
        'time': time_text,
        'location': location_text,
    }


def _conflict_subtitle(identity: dict) -> str:
    """Common name, date, time and place, without the parts that are missing."""
    parts = (str(identity.get(key) or '').strip() for key in ('common_name', 'date', 'time', 'location'))
    return ' · '.join(part for part in parts if part and part != '—')


#: Word pairs compared at most for one value, so that the window never stalls.
_MAX_WORD_COMPARISONS = 160_000


def _difference_html(text: str, other: str, mark: str) -> str:
    """``text`` as HTML, with the words that ``other`` does not have marked.

    ``mark`` is the CSS of the marker. Texts with little in common are marked
    whole: single shared words would only make them harder to read.
    """
    def plain(part: str) -> str:
        return html.escape(part).replace('\n', '<br>')

    def marked(part: str) -> str:
        core = part.strip()
        if not core:
            return f'<span style="{mark}">{plain(part).replace(" ", "&nbsp;")}</span>'
        before, after = part.split(core, 1)
        return f'{plain(before)}<span style="{mark}">{plain(core)}</span>{plain(after)}'

    if text == other:
        return plain(text)
    words, other_words = re.findall(r'\s+|\S+', text), re.findall(r'\s+|\S+', other)
    # The unchanged start and end first: a long note usually differs in one place.
    limit = min(len(words), len(other_words))
    start = next((i for i in range(limit) if words[i] != other_words[i]), limit)
    limit -= start
    end = next((i for i in range(limit) if words[-1 - i] != other_words[-1 - i]), limit)
    middle, other_middle = words[start:len(words) - end], other_words[start:len(other_words) - end]
    parts = [(True, words[:start])]
    if len(middle) * len(other_middle) > _MAX_WORD_COMPARISONS:
        parts.append((False, middle))       # two long rewritten texts: too slow to match word by word
    else:
        matcher = difflib.SequenceMatcher(None, middle, other_middle, autojunk=False)
        parts += [(tag == 'equal', middle[a:b]) for tag, a, b, _c, _d in matcher.get_opcodes()]
    parts.append((True, words[len(words) - end:]))
    shared = sum(len(''.join(part).strip()) for same, part in parts if same)
    if shared * 2 < max(len(text), len(other)) * 0.8:
        return marked(text)
    return ''.join((plain if same else marked)(''.join(part)) for same, part in parts if part)


_SIDE_ICONS = {
    'local': '<rect x="4" y="5" width="16" height="11" rx="1.5"/><path d="M2 19.5h20"/>',
    'cloud': '<path d="M7 18.5h10a4 4 0 0 0 .6-8A6 6 0 0 0 6.2 9.8 4.4 4.4 0 0 0 7 18.5z"/>',
}


def _side_icon(side: str) -> QPixmap:
    """The computer or the cloud, in white for the coloured column heading."""
    svg = ('<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 24 24" fill="none" stroke="#ffffff" '
           f'stroke-width="2" stroke-linecap="round" stroke-linejoin="round">{_SIDE_ICONS[side]}</svg>')
    pixmap = QPixmap(40, 40)
    pixmap.fill(Qt.transparent)
    painter = QPainter(pixmap)
    QSvgRenderer(QByteArray(svg.encode())).render(painter)
    painter.end()
    pixmap.setDevicePixelRatio(2)
    return pixmap


def _is_dark(widget: QWidget) -> bool:
    return widget.palette().color(QPalette.Window).lightnessF() < 0.5


def _mark_css(widget: QWidget) -> str:
    """The marker for text that differs."""
    if _is_dark(widget):
        return 'background-color: #6b5614; color: #fff3c4;'
    return 'background-color: #ffe08a; color: #1e293b;'


def _dialog_style(widget: QWidget) -> str:
    """One colour per side, green for this computer and blue for the cloud."""
    dark = _is_dark(widget)
    card, border, dim = ('#262b30', '#46505a', '#98a3ae') if dark else ('#ffffff', '#d5dde5', '#64748b')
    text = '#f1f5f9' if dark else '#1e293b'
    local, cloud = ('#5aa597', '#5b9be0') if dark else ('#3f776d', '#2c69b0')
    local_fill, cloud_fill = ('#1f3a35', '#1d3350') if dark else ('#e4f1ee', '#e5effb')
    return f"""
        QLabel#conflictTitle {{ font-size: 18px; font-weight: 700; }}
        QLabel#dimText, QLabel#consequenceDevice, QLabel#consequenceCloud {{ color: {dim}; }}
        QLabel#rowLabel {{ font-weight: 600; }}
        QFrame#sideHeading[side="local"] {{ background-color: #3f776d; border-radius: 8px; }}
        QFrame#sideHeading[side="cloud"] {{ background-color: #2c69b0; border-radius: 8px; }}
        QFrame#sideHeading QLabel {{ color: #ffffff; font-size: 15px; font-weight: 700; background: transparent; }}
        QFrame#sideCard {{ background-color: {card}; border: 2px solid {border}; border-radius: 10px; }}
        QFrame#sideCard QLabel, QFrame#sideCard QRadioButton {{ background: transparent; }}
        QFrame#sideCard[chosen="yes"][side="local"] {{ background-color: {local_fill}; border-color: {local}; }}
        QFrame#sideCard[chosen="yes"][side="cloud"] {{ background-color: {cloud_fill}; border-color: {cloud}; }}
        QFrame#sideCard[chosen="no"] QLabel#cardText {{ color: {dim}; }}
        QFrame#sideCard QRadioButton::indicator {{
            width: 16px; height: 16px; border: 2px solid {dim}; border-radius: 10px; background-color: {card};
        }}
        QFrame#sideCard QRadioButton::indicator:checked {{
            width: 8px; height: 8px; border: 6px solid {local}; border-radius: 10px; background-color: #ffffff;
        }}
        QFrame#sideCard[side="cloud"] QRadioButton::indicator:checked {{ border-color: {cloud}; }}
        QFrame#sideCard[side="local"] QRadioButton::indicator:focus {{ border-color: {local}; }}
        QFrame#sideCard[side="cloud"] QRadioButton::indicator:focus {{ border-color: {cloud}; }}
        QFrame#emptySide {{ background: transparent; border: 2px dashed {border}; border-radius: 10px; }}
        QFrame#emptySide QLabel {{ color: {dim}; }}
        QPushButton#sideButton, QPushButton#plainButton {{
            background: {card}; border: 1px solid {border}; color: {text}; border-radius: 8px;
        }}
        QPushButton#sideButton[side="local"] {{ color: {local}; border-color: {local}; }}
        QPushButton#sideButton[side="cloud"] {{ color: {cloud}; border-color: {cloud}; }}
        QPushButton#sideButton:hover, QPushButton#plainButton:hover {{ background: {border}; }}
        QPushButton#sideButton:disabled, QPushButton#plainButton:disabled {{ color: {dim}; border-color: {border}; }}
    """


def _read_only_cloud_client() -> SporelyCloudClient | None:
    """Build a fixed-token client without invoking any login or refresh path."""
    settings = get_app_settings()
    access_token = str(settings.get('cloud_access_token') or '').strip()
    user_id = str(settings.get('cloud_user_id') or '').strip()
    if not access_token or not user_id:
        return None
    try:
        payload_part = access_token.split('.')[1]
        payload_part += '=' * (-len(payload_part) % 4)
        payload = json.loads(base64.urlsafe_b64decode(payload_part.encode('ascii')))
        if float(payload.get('exp') or 0) <= time.time():
            raise CloudSyncError('Authentication expired; sign in again to review cloud differences.')
    except CloudSyncError:
        raise
    except Exception as exc:
        raise CloudSyncError('Stored cloud authentication is invalid; sign in again.') from exc
    # A dedicated fixed-token subclass — see utils/cloud_sync.py.  Every
    # request this instance makes has ``refresh_on_auth_error=False``; refresh,
    # login, save-credentials, clear-session, and clear-credentials all
    # short-circuit or raise.  The conflict detail worker and the thumbnail
    # worker both instantiate this class; neither can rotate or persist
    # tokens even under authentication failure.
    return SporelyReadOnlyCloudClient(
        access_token=access_token, user_id=user_id, refresh_token=None
    )


class ConflictDetailWorker(QThread):
    """Load one comparison without blocking Qt's event loop."""

    loaded = Signal(int, str, object)
    failed = Signal(int, str, str)

    def __init__(self, generation: int, key: str, conflict: dict, parent=None):
        super().__init__(parent)
        self.generation = generation
        self.key = key
        self.conflict = dict(conflict)

    def run(self) -> None:
        try:
            if self.isInterruptionRequested():
                return
            client = _read_only_cloud_client()
            if client is None:
                raise CloudSyncError('Authentication expired')
            detail = get_conflict_detail(
                client,
                int(self.conflict.get('local_id') or 0),
                str(self.conflict.get('cloud_id') or '').strip() or None,
            )
            if self.isInterruptionRequested():
                return
            self.loaded.emit(self.generation, self.key, detail)
        except Exception as exc:
            self.failed.emit(self.generation, self.key, str(exc))


class ConflictThumbnailWorker(QThread):
    """Read a local image or download a cloud image; never mutates sync state."""

    loaded = Signal(int, str, QByteArray)
    failed = Signal(int, str, str)

    def __init__(self, generation: int, cache_key: str, side: str, source: str, parent=None):
        super().__init__(parent)
        self.generation = generation
        self.cache_key = cache_key
        self.side = side
        self.source = source

    def run(self) -> None:
        try:
            if self.isInterruptionRequested():
                return
            if not self.source:
                raise CloudSyncError('Image location is unavailable')
            if self.side == 'local':
                path = _resolve_existing_local_image_asset_path(self.source)
                if path is None:
                    raise CloudSyncError('Local file unavailable')
                reader = QImageReader(str(path))
                reader.setAutoTransform(True)
                source_size = reader.size()
                if source_size.isValid():
                    source_size.scale(_PREVIEW_SIZE, Qt.KeepAspectRatio)
                    reader.setScaledSize(source_size)
                preview = reader.read()
                if preview.isNull():
                    raise CloudSyncError(reader.errorString() or 'Local file unavailable')
                encoded = QByteArray()
                buffer = QBuffer(encoded)
                buffer.open(QIODevice.WriteOnly)
                if not preview.save(buffer, 'PNG'):
                    raise CloudSyncError('Could not create local thumbnail')
                data = bytes(encoded)
            else:
                client = _read_only_cloud_client()
                if client is None:
                    raise CloudSyncError('Authentication expired')
                with tempfile.TemporaryDirectory(prefix='sporely_conflict_thumb_') as directory:
                    destination = Path(directory) / 'thumbnail'
                    downloaded = client.download_image_file_read_only(self.source, destination)
                    data = Path(downloaded).read_bytes()
            if not data:
                raise CloudSyncError('Image is unavailable')
            if self.isInterruptionRequested():
                return
            self.loaded.emit(self.generation, self.cache_key, QByteArray(data))
        except Exception as exc:
            self.failed.emit(self.generation, self.cache_key, str(exc))


_ACTIVE_COMPARISON_WORKERS: set[QThread] = set()


def _retain_worker(worker: QThread) -> None:
    """Keep a parentless network worker alive until its blocking read returns."""
    _ACTIVE_COMPARISON_WORKERS.add(worker)

    def _release() -> None:
        _ACTIVE_COMPARISON_WORKERS.discard(worker)
        worker.deleteLater()

    worker.finished.connect(_release)


def _decode_preview(data: QByteArray) -> QPixmap:
    """The photo the right way up, at preview size (null if unreadable)."""
    buffer = QBuffer()
    buffer.setData(data)
    buffer.open(QIODevice.ReadOnly)
    reader = QImageReader(buffer)
    reader.setAutoTransform(True)
    size = reader.size()
    if size.isValid() and (size.width() > _PREVIEW_SIZE.width() or size.height() > _PREVIEW_SIZE.height()):
        size.scale(_PREVIEW_SIZE, Qt.KeepAspectRatio)
        reader.setScaledSize(size)
    return QPixmap.fromImage(reader.read())


class PhotoThumb(QLabel):
    """One photo, cropped to fill its frame, or ``whole`` inside it."""

    def __init__(self, side: str, image: dict, size: QSize, parent=None):
        super().__init__(parent)
        self.side = side
        self.image = dict(image or {})
        self._size = size
        self.whole = False
        self._photo: QPixmap | None = None
        self.setAlignment(Qt.AlignCenter)
        self.setWordWrap(True)
        self.setStyleSheet('background: #25282d; color: #b6bfca; border-radius: 8px; font-size: 11px;')

    def sizeHint(self) -> QSize:
        return self._size

    def minimumSizeHint(self) -> QSize:
        return QSize(min(self._size.width(), 60), min(self._size.height(), 60))

    def hasHeightForWidth(self) -> bool:
        return False

    def show_loading(self) -> None:
        self.setText(self.tr('Loading…'))

    def show_error(self, message: str) -> None:
        lowered = str(message or '').lower()
        if 'auth' in lowered or 'login' in lowered:
            text = self.tr('Authentication expired')
        else:
            text = self.tr('Photo not available')
        self.setText(text)
        self.setToolTip(str(message or text))

    def show_photo(self, photo: QPixmap) -> None:
        self._photo = photo
        self.setText('')
        self.update()

    def paintEvent(self, event) -> None:
        if self._photo is None:
            super().paintEvent(event)
            return
        frame = QRectF(self.rect())
        photo = QRectF(self._photo.rect())
        scales = (frame.width() / photo.width(), frame.height() / photo.height())
        if self.whole:
            shown = photo
            fitted = QRectF(0, 0, photo.width() * min(scales), photo.height() * min(scales))
            fitted.moveCenter(frame.center())
            frame = fitted
        else:
            shown = QRectF(0, 0, frame.width() / max(scales), frame.height() / max(scales))
            shown.moveCenter(photo.center())
        painter = QPainter(self)
        painter.setRenderHints(QPainter.Antialiasing | QPainter.SmoothPixmapTransform)
        outline = QPainterPath()
        outline.addRoundedRect(frame, 8, 8)
        painter.setClipPath(outline)
        painter.drawPixmap(frame, self._photo, shown)
        painter.end()


class SideCard(QFrame):
    """What one side has. A click anywhere on it chooses its only radio button;
    with several, a click on a button's text chooses that one."""

    def __init__(self, side: str, parent=None):
        super().__init__(parent)
        self.setObjectName('sideCard')
        self.setProperty('side', side)
        self.side = side
        self.radios: list[QRadioButton] = []
        self._labels: dict[QLabel, QRadioButton] = {}
        self.setSizePolicy(QSizePolicy.Ignored, QSizePolicy.Preferred)
        self._row = QHBoxLayout(self)
        self._row.setContentsMargins(12, 9, 12, 9)
        self._row.setSpacing(12)
        self._text = QVBoxLayout()
        self._text.setSpacing(3)
        self._row.addLayout(self._text, 1)

    def add_thumb(self, thumb: PhotoThumb) -> None:
        thumb.setSizePolicy(QSizePolicy.Fixed, QSizePolicy.Fixed)
        self._row.insertWidget(self._row.count() - 1, thumb, 0, Qt.AlignVCenter)

    def add_text(self, content: str, *, dim: bool = False, name: str = '') -> QLabel:
        """``content`` is HTML: escape anything that came from the user."""
        label = QLabel(content, self)
        label.setTextFormat(Qt.RichText)
        label.setObjectName(name or ('dimText' if dim else 'cardText'))
        label.setWordWrap(True)
        self._text.addWidget(label)
        return label

    def add_side_choice(self, name: str) -> QRadioButton:
        """The radio button that keeps this side."""
        radio = QRadioButton(self)
        radio.setAccessibleName(name)
        self.radios.append(radio)
        self._row.addWidget(radio, 0, Qt.AlignVCenter)
        self.setCursor(Qt.PointingHandCursor)
        return radio

    def add_action_choice(self, text: str) -> QRadioButton:
        """One of several things to do with what only this side has."""
        radio = QRadioButton(self)
        radio.setAccessibleName(text)
        self.radios.append(radio)
        # A label of its own: the text of a radio button cannot wrap.
        label = QLabel(text, self)
        label.setTextFormat(Qt.PlainText)
        label.setWordWrap(True)
        label.setCursor(Qt.PointingHandCursor)
        self._labels[label] = radio
        line = QHBoxLayout()
        line.setSpacing(8)
        line.addWidget(radio)
        line.addWidget(label, 1)
        self._text.addLayout(line)
        return radio

    def set_chosen(self, chosen: str) -> None:
        self.setProperty('chosen', chosen)
        for widget in (self, *self.findChildren(QLabel)):
            widget.style().unpolish(widget)
            widget.style().polish(widget)

    def mouseReleaseEvent(self, event) -> None:
        position = event.position().toPoint()
        if event.button() == Qt.LeftButton and self.rect().contains(position):
            radio = self._labels.get(self.childAt(position))
            if radio is None and len(self.radios) == 1 and not self._labels:
                radio = self.radios[0]
            if radio is not None:
                radio.click()
        super().mouseReleaseEvent(event)


class CloudConflictDialog(QDialog):
    def __init__(self, parent=None, *, conflicts: list[dict] | None = None, prepare_images_cb=None):
        super().__init__(parent)
        self.setWindowTitle(self.tr('Review cloud sync conflicts'))
        self.setModal(True)
        self.resize(1240, 820)
        self.setStyleSheet(_dialog_style(self))
        self._prepare_images_cb = prepare_images_cb
        self._conflicts = [dict(row or {}) for row in (conflicts or [])]
        self._detail_cache: dict[str, dict] = {}
        self._detail_workers: set[ConflictDetailWorker] = set()
        self._thumbnail_workers: set[ConflictThumbnailWorker] = set()
        # As loaded, then as the one decoded photo every card shares, or an error.
        self._thumbnail_cache: dict[str, QByteArray | QPixmap | str] = {}
        self._thumbnail_cards: dict[str, list[PhotoThumb]] = {}
        self._selection_generation = 0
        self._closing = False
        self._current_detail: dict | None = None
        self._choice_groups: dict[str, QButtonGroup] = {}
        self._choice_specs: dict[str, dict] = {}
        # Dependent rows (an assessment, a country) follow the side chosen
        # for their taxon or point until the user picks them on their own.
        self._choice_units: dict[str, str] = {}
        self._dependent_overridden: set[str] = set()
        self._following_dependency = False
        self.decisions: list[dict] = []
        self.resolved_any = False
        # B1: In-dialog apply.  We keep the failing conflict visible in the
        # list, retain its most-recent selection map, and carry the resolver's
        # partial_result so retry can skip already-completed operations.
        self._apply_worker: ConflictPlanApplyWorker | None = None
        self._pending_selection: dict[str, str] = {}
        self._pending_conflict_key: str | None = None
        self._row = -1

        root = QVBoxLayout(self)
        root.setContentsMargins(16, 14, 16, 14)
        root.setSpacing(10)
        root.addLayout(self._build_heading())
        self._status_label = QLabel('', self)
        self._status_label.setWordWrap(True)
        self._status_label.hide()
        root.addWidget(self._status_label)
        self._side_headings = self._build_side_headings()
        root.addWidget(self._side_headings)

        self._scroll = QScrollArea(self)
        self._scroll.setWidgetResizable(True)
        self._scroll.setFrameShape(QFrame.NoFrame)
        self._scroll.setHorizontalScrollBarPolicy(Qt.ScrollBarAlwaysOff)
        self._scroll.viewport().installEventFilter(self)
        self._rows = QWidget(self._scroll)
        rows_outer = QVBoxLayout(self._rows)
        rows_outer.setContentsMargins(0, 0, 0, 0)
        self._rows_layout = QVBoxLayout()
        self._rows_layout.setSpacing(8)
        rows_outer.addLayout(self._rows_layout)
        rows_outer.addStretch(1)
        self._scroll.setWidget(self._rows)
        root.addWidget(self._scroll, 1)
        root.addLayout(self._build_actions())

        self._set_resolution_enabled(False)
        if self._conflicts:
            self._select_row(0)
        else:
            self._update_navigation()
            self._side_headings.hide()
            self._show_status(self.tr('No unresolved Sporely Cloud conflicts.'), 'success')

    def _build_heading(self) -> QHBoxLayout:
        heading = QHBoxLayout()
        names = QVBoxLayout()
        names.setSpacing(2)
        self._title_label = QLabel('', self)
        self._title_label.setObjectName('conflictTitle')
        self._title_label.setWordWrap(True)
        names.addWidget(self._title_label)
        self._identity_label = QLabel('', self)
        self._identity_label.setObjectName('dimText')
        self._identity_label.setWordWrap(True)
        names.addWidget(self._identity_label)
        heading.addLayout(names, 1)
        self._position_label = QLabel('', self)
        self._position_label.setObjectName('dimText')
        heading.addWidget(self._position_label)
        self._previous_btn = self._plain_button('‹')
        self._previous_btn.setAccessibleName(self.tr('Previous observation'))
        self._previous_btn.clicked.connect(lambda: self._select_row(self._row - 1))
        heading.addWidget(self._previous_btn)
        self._next_btn = self._plain_button('›')
        self._next_btn.setAccessibleName(self.tr('Next observation'))
        self._next_btn.clicked.connect(lambda: self._select_row(self._row + 1))
        heading.addWidget(self._next_btn)
        return heading

    def _build_side_headings(self) -> QWidget:
        def heading(side: str, text: str) -> QFrame:
            frame = QFrame(self)
            frame.setObjectName('sideHeading')
            frame.setProperty('side', side)
            frame.setSizePolicy(QSizePolicy.Ignored, QSizePolicy.Preferred)
            layout = QHBoxLayout(frame)
            layout.setContentsMargins(12, 7, 12, 7)
            icon = QLabel(frame)
            icon.setPixmap(_side_icon(side))
            layout.addWidget(icon)
            layout.addWidget(QLabel(text, frame), 1)
            return frame

        return self._row_widget(
            self, '', heading('local', self.tr('This computer')), heading('cloud', self.tr('Sporely Cloud')),
            hint=self.tr('Click the one to keep'),
        )

    def _build_actions(self) -> QHBoxLayout:
        actions = QHBoxLayout()
        self._keep_local_btn = QPushButton(self.tr('Use all from this computer'), self)
        self._keep_local_btn.setProperty('side', 'local')
        self._keep_local_btn.clicked.connect(lambda: self._apply_preset('local'))
        self._keep_remote_btn = QPushButton(self.tr('Use all from the cloud'), self)
        self._keep_remote_btn.setProperty('side', 'cloud')
        self._keep_remote_btn.clicked.connect(lambda: self._apply_preset('cloud'))
        for button in (self._keep_local_btn, self._keep_remote_btn):
            button.setObjectName('sideButton')
            button.setAutoDefault(False)
            actions.addWidget(button)
        more = QMenu(self)
        self._merge_action = QAction(self.tr('Copy what only one side has, clear the rest'), self)
        self._merge_action.triggered.connect(lambda: self._apply_preset('safe'))
        self._show_matching_action = QAction(self.tr('Also show what is the same'), self)
        self._show_matching_action.setCheckable(True)
        self._show_matching_action.toggled.connect(self._matching_visibility_changed)
        self._refresh_action = QAction(self.tr('Compare again'), self)
        self._refresh_action.triggered.connect(self._refresh_current_detail)
        more.addActions([self._merge_action, self._show_matching_action, self._refresh_action])
        self._more_btn = self._plain_button(self.tr('More'))
        self._more_btn.setMenu(more)
        actions.addWidget(self._more_btn)
        actions.addStretch(1)
        self._left_label = QLabel('', self)
        self._left_label.setObjectName('dimText')
        actions.addWidget(self._left_label)
        self._review_later_btn = self._plain_button(self.tr('Decide later'))
        self._review_later_btn.setToolTip(self.tr(
            'Closes without changing this observation. It is shown again at a later sync.'
        ))
        self._review_later_btn.clicked.connect(self.reject)
        self._review_later_btn.setDefault(True)
        actions.addWidget(self._review_later_btn)
        self._apply_btn = QPushButton(self.tr('Apply'), self)
        self._apply_btn.setAutoDefault(False)
        self._apply_btn.clicked.connect(self._apply_selected_changes)
        actions.addWidget(self._apply_btn)
        return actions

    def _plain_button(self, text: str) -> QPushButton:
        button = QPushButton(text, self)
        button.setObjectName('plainButton')
        button.setAutoDefault(False)
        return button

    def _row_widget(self, parent: QWidget, label: str, left: QWidget, right: QWidget,
                    *, hint: str = '', tooltip: str = '') -> QWidget:
        """This computer on the left, the cloud on the right, the name between."""
        row = QWidget(parent)
        layout = QHBoxLayout(row)
        layout.setContentsMargins(0, 0, 0, 0)
        layout.setSpacing(10)
        middle = QWidget(row)
        # The same width in every row, so that the two sides line up.
        middle.setFixedWidth(self.fontMetrics().averageCharWidth() * 17)
        middle_layout = QVBoxLayout(middle)
        middle_layout.setContentsMargins(0, 0, 0, 0)
        middle_layout.setSpacing(2)
        middle_layout.addStretch(1)
        for text, name in ((label, 'rowLabel'), (hint, 'dimText')):
            if text:
                widget = QLabel(text, middle)
                widget.setTextFormat(Qt.PlainText)
                widget.setObjectName(name)
                widget.setAlignment(Qt.AlignCenter)
                widget.setWordWrap(True)
                middle_layout.addWidget(widget)
        middle_layout.addStretch(1)
        middle.setToolTip(tooltip)
        layout.addWidget(left, 1)
        layout.addWidget(middle)
        layout.addWidget(right, 1)
        return row

    def eventFilter(self, watched, event):
        if event.type() == QEvent.Resize and watched is self._scroll.viewport():
            # The headings stay above the scrolled rows and line up with them.
            self._side_headings.layout().setContentsMargins(
                0, 0, self._scroll.width() - self._scroll.viewport().width(), 0)
        return super().eventFilter(watched, event)

    def _key(self, conflict: dict) -> str:
        return f"{int(conflict.get('local_id') or 0)}::{str(conflict.get('cloud_id') or '').strip()}"

    def _current_conflict(self) -> dict | None:
        return dict(self._conflicts[self._row]) if 0 <= self._row < len(self._conflicts) else None

    def _select_row(self, row: int) -> None:
        if not 0 <= row < len(self._conflicts):
            return
        self._row = row
        self._update_navigation()
        # Changing the selected conflict discards the choices kept from a
        # failed Apply of another conflict.
        if self._key(self._conflicts[row]) != self._pending_conflict_key:
            self._pending_selection = {}
            self._pending_conflict_key = None
        self._selection_generation += 1
        self._show_loading()
        self._start_detail_load(row)

    def _update_navigation(self) -> None:
        count = len(self._conflicts)
        for widget in (self._position_label, self._previous_btn, self._next_btn):
            widget.setVisible(count > 1)
        self._position_label.setText(self.tr('Observation {number} of {count}').format(
            number=self._row + 1, count=count))
        # An Apply that is running stays in view until it is done.
        idle = self._apply_worker is None
        self._previous_btn.setEnabled(idle and self._row > 0)
        self._next_btn.setEnabled(idle and self._row < count - 1)

    def _start_detail_load(self, row: int, *, force: bool = False) -> None:
        if not 0 <= row < len(self._conflicts):
            return
        conflict = self._conflicts[row]
        key = self._key(conflict)
        if not force and key in self._detail_cache:
            if row == self._row:
                self._populate_detail(self._detail_cache[key])
            return
        generation = self._selection_generation
        worker = ConflictDetailWorker(generation, key, conflict)
        _retain_worker(worker)
        self._detail_workers.add(worker)
        worker.loaded.connect(self._detail_loaded)
        worker.failed.connect(self._detail_failed)
        worker.finished.connect(lambda worker=worker: self._detail_workers.discard(worker))
        worker.start()

    def _detail_loaded(self, generation: int, key: str, detail: object) -> None:
        if self._closing or generation != self._selection_generation or not isinstance(detail, dict):
            return
        self._detail_cache[key] = dict(detail)
        # Defensive auto-skip (race protection): if the caller-side final gate
        # missed a candidate — or state changed between the gate and now — and
        # the loaded detail has no manual conflicts, remove it silently.  No
        # decision is recorded; no write occurs.  If the list becomes empty
        # the dialog accepts and closes without a message box.
        if not detail.get('has_manual_conflicts', True) and (
            detail.get('field_rows') is not None
            and detail.get('image_pairs') is not None
        ):
            self._auto_skip_nonmanual_conflict(key)
            return
        current = self._current_conflict()
        if current and self._key(current) == key:
            self._populate_detail(detail)

    def _auto_skip_nonmanual_conflict(self, key: str) -> None:
        """Remove a candidate whose loaded detail is not manual, show the next.

        Never opens a dialog, never writes, never adds a decision.  If the
        list becomes empty the dialog accepts silently.
        """
        idx = None
        for row, conflict in enumerate(self._conflicts):
            if self._key(conflict) == key:
                idx = row
                break
        if idx is None:
            return
        del self._conflicts[idx]
        if self._conflicts:
            self._select_row(min(idx, len(self._conflicts) - 1))
        else:
            # No manual conflicts remain — close the dialog without prompting.
            self.accept()

    def _detail_failed(self, generation: int, key: str, message: str) -> None:
        if self._closing or generation != self._selection_generation:
            return
        current = self._current_conflict()
        if not current or self._key(current) != key:
            return
        lowered = message.lower()
        friendly = self.tr('Authentication expired') if 'auth' in lowered or 'login' in lowered else self.tr('Could not load cloud details')
        self._title_label.setText(self.tr('This observation could not be compared'))
        self._refresh_action.setEnabled(True)
        self._show_status(f'{friendly}: {message}', 'error')

    def _show_loading(self) -> None:
        self._current_detail = None
        self._title_label.setText(self.tr('Loading comparison…'))
        self._identity_label.clear()
        self._clear_rows()
        self._show_status('', 'info')
        self._set_resolution_enabled(False)
        self._refresh_action.setEnabled(False)
        self._left_label.clear()

    def _populate_detail(self, detail: dict) -> None:
        self._current_detail = dict(detail)
        self._dependent_overridden.clear()
        identity = _conflict_identity(detail)
        self._title_label.setText(str(identity['species']))
        self._title_label.setToolTip(self.tr('This computer: {local} · Sporely Cloud: {cloud}').format(
            local=detail.get('local_id') or '—', cloud=detail.get('cloud_id') or '—'))
        self._identity_label.setText(_conflict_subtitle(identity))
        self._populate_rows()
        self._scroll.verticalScrollBar().setValue(0)
        self._configure_actions(detail)
        self._refresh_action.setEnabled(True)

    # -- the rows ---------------------------------------------------------

    def _clear_rows(self) -> None:
        self._thumbnail_cards.clear()
        self._choice_groups.clear()
        self._choice_specs.clear()
        self._choice_units.clear()
        while self._rows_layout.count():
            widget = self._rows_layout.takeAt(0).widget()
            if widget:
                # Hidden at once: a removed row never paints over the new
                # rows before its deferred deletion runs.
                widget.hide()
                widget.deleteLater()

    def _populate_rows(self) -> None:
        """The photos first, then what is written, then the microscope photos."""
        self._clear_rows()
        detail = self._current_detail or {}
        pairs = detail.get('image_pairs') or []
        self._add_field_photo_strip(detail.get('photo_pairs', pairs))
        show_matching = self._show_matching_action.isChecked()
        shown = [pair for pair in pairs if show_matching or str(pair.get('status') or '') != 'same']
        for pair in shown:
            if self._is_field_photo(pair):
                self._add_photo_pair(pair)
        self._add_field_rows(detail.get('field_rows') or [])
        for pair in shown:
            if not self._is_field_photo(pair):
                self._add_photo_pair(pair)

    def _matching_visibility_changed(self, _checked: bool) -> None:
        if self._current_detail is None:
            return
        # The rows are built again: what is already chosen stays chosen.
        chosen = {key: self._selected_choice(key) for key in self._choice_groups}
        self._populate_rows()
        self._restore_choices(chosen)
        self._update_apply_enabled()

    def _restore_choices(self, chosen: dict) -> None:
        """Set choices as they were, without one row deciding another."""
        self._following_dependency = True
        try:
            for key, value in chosen.items():
                if value:
                    self._set_choice(key, value)
        finally:
            self._following_dependency = False

    def _add_row(self, label: str, left: QWidget, right: QWidget, *, hint: str = '', tooltip: str = '') -> QWidget:
        row = self._row_widget(self._rows, label, left, right, hint=hint, tooltip=tooltip)
        self._rows_layout.addWidget(row)
        return row

    def _empty_side(self, text: str) -> QFrame:
        frame = QFrame(self._rows)
        frame.setObjectName('emptySide')
        frame.setSizePolicy(QSizePolicy.Ignored, QSizePolicy.Preferred)
        layout = QVBoxLayout(frame)
        label = QLabel(text, frame)
        label.setAlignment(Qt.AlignCenter)
        label.setWordWrap(True)
        layout.addWidget(label)
        return frame

    def _add_choice(self, key: str, spec: dict, options: list[tuple[str, QRadioButton, SideCard]],
                    parent: QWidget) -> None:
        """One decision: its radio buttons, on one card or one on each side."""
        group = QButtonGroup(parent)
        group.setExclusive(True)
        for value, button, _card in options:
            button.setProperty('choice_value', value)
            group.addButton(button)

        def show_choice() -> None:
            checked = group.checkedButton()
            for card in {id(card): card for _value, _button, card in options}.values():
                card.set_chosen('' if checked is None else 'yes' if checked in card.radios else 'no')

        def toggled(button, checked: bool) -> None:
            show_choice()
            if checked:
                self._choice_toggled(key, button)
            self._update_apply_enabled()

        group.buttonToggled.connect(toggled)
        # A click (also on the already-selected side) is the user's own
        # choice of a dependent row: it no longer follows its taxon or point.
        group.buttonClicked.connect(lambda _button: self._choice_clicked(key))
        self._choice_groups[key] = group
        self._choice_specs[key] = dict(spec)

    def _choice_clicked(self, key: str) -> None:
        if self._choice_units.get(key) in _DEPENDENT_UNIT_OF.values():
            self._dependent_overridden.add(key)

    def _choice_toggled(self, key: str, button) -> None:
        """A taxon or point choice sets its dependent row (assessment,
        country) to the same side, unless the user chose that row."""
        unit = self._choice_units.get(key)
        if unit in _DEPENDENT_UNIT_OF.values() and not self._following_dependency:
            self._dependent_overridden.add(key)
            return
        value = str(button.property('choice_value'))
        dependent = _DEPENDENT_UNIT_OF.get(unit or '')
        if self._following_dependency or not unit:
            return
        self._following_dependency = True
        try:
            # The rows of one unit (genus and species, the identity) are
            # decided from one side: choosing one sets the others.
            for other, other_unit in self._choice_units.items():
                if other != key and other_unit == unit:
                    self._set_choice(other, value)
            if dependent is not None:
                for other, other_unit in self._choice_units.items():
                    if other_unit == dependent and other not in self._dependent_overridden:
                        self._set_choice(other, value)
        finally:
            self._following_dependency = False

    def _selected_choice(self, key: str) -> str | None:
        group = self._choice_groups.get(key)
        button = group.checkedButton() if group else None
        return str(button.property('choice_value')) if button else None

    def _set_choice(self, key: str, value: str) -> None:
        group = self._choice_groups.get(key)
        if group is None:
            return
        for button in group.buttons():
            if str(button.property('choice_value')) == value:
                button.setChecked(True)
                return

    # -- photos -----------------------------------------------------------

    @staticmethod
    def _is_field_photo(pair: dict) -> bool:
        image = pair.get('local') or pair.get('remote') or {}
        return str(image.get('image_type') or 'field').strip().lower() != 'microscope'

    def _thumb(self, side: str, image: dict, size: QSize, parent: QWidget) -> PhotoThumb:
        thumb = PhotoThumb(side, image, size, parent)
        self._queue_thumbnail(self._selection_generation, thumb)
        return thumb

    def _photo_card(self, side: str, image: dict) -> SideCard:
        card = SideCard(side, self._rows)
        card.add_thumb(self._thumb(side, image, QSize(112, 76), card))
        return card

    def _add_field_photo_strip(self, pairs: list[dict]) -> None:
        """The field photos of each side, large: first those both sides have."""
        pairs = sorted(pairs, key=lambda pair: not (pair.get('local') and pair.get('remote')))
        # Each side from its own files: a linked cloud photo can be another file.
        # The two sides can also differ in what kind of photo it is.
        local, cloud = ([(side, pair[key]) for pair in pairs
                         if pair.get(key) and self._is_field_photo({'local': pair[key]})]
                        for side, key in (('local', 'local'), ('cloud', 'remote')))
        if not local and not cloud:
            return

        # A single photo has the room to be shown whole, also an upright one.
        single = max(len(local), len(cloud)) == 1
        height = 260 if single else 190

        def strip(photos: list[tuple[str, dict]]) -> QWidget:
            if not photos:
                return self._empty_side(self.tr('No field photos'))
            widget = QWidget(self._rows)
            widget.setSizePolicy(QSizePolicy.Ignored, QSizePolicy.Preferred)
            layout = QHBoxLayout(widget)
            layout.setContentsMargins(0, 0, 0, 0)
            layout.setSpacing(8)
            for index, (side, image) in enumerate(photos[:3]):
                thumb = self._thumb(side, image, QSize(240, height), widget)
                thumb.whole = single
                thumb.setSizePolicy(QSizePolicy.Ignored, QSizePolicy.Fixed)
                layout.addWidget(thumb, 1 if index else 2)
            return widget

        more = max(len(local), len(cloud)) - 3
        self._add_row(self.tr('Field photos'), strip(local), strip(cloud),
                      hint=self.tr('{count} more').format(count=more) if more > 0 else '')

    def _add_photo_pair(self, pair: dict) -> None:
        local, remote, held_copy = pair.get('local'), pair.get('remote'), pair.get('held_copy')
        label = self.tr('Field photo') if self._is_field_photo(pair) else self.tr('Microscope photo')
        image = local or remote or {}
        tooltip = self.tr('This computer: {local} · Sporely Cloud: {cloud}').format(
            local=image.get('local_id') or '—', cloud=image.get('cloud_id') or '—')
        hint = ''
        if pair.get('possible_counterpart'):
            hint = self.tr('Perhaps the same photo as in another row')
        elif pair.get('presentation_differences'):
            hint = self.tr("The photo order differs. This computer's order is used.")
        details = pair.get('metadata_diff_details') or []
        reasons = pair.get('identity_conflict_reasons') or []
        if details and local and remote:
            self._add_photo_details_row(label, local, remote, details, hint, tooltip)
        elif local and remote:
            if reasons or self._show_matching_action.isChecked():
                cards = (self._photo_card('local', local), self._photo_card('cloud', remote))
                if pair.get('status') == 'same':
                    for card in cards:
                        card.add_text(self.tr('Same on both sides'), dim=True)
                self._add_row(label, *cards, hint=hint, tooltip=tooltip)
        elif local:
            card = self._photo_card('local', local)
            self._add_one_sided(
                f"image:local:{local.get('local_id') or ''}",
                {'kind': 'image', 'side': 'local_only', 'identity': str(local.get('local_id') or ''),
                 'local_id': local.get('local_id'), 'cloud_id': local.get('cloud_id'), 'required': True},
                card, [('upload', self.tr('Copy to the cloud')),
                       ('keep_local', self.tr('Leave it only on this computer'))],
                label, self._empty_side(self.tr('Not in the cloud')), hint, tooltip)
        elif remote:
            card = self._photo_card('cloud', remote)
            options = [('download', self.tr('Copy to this computer')),
                       ('keep_cloud', self.tr('Leave it only in the cloud'))]
            if held_copy:
                other = self._photo_card('local', held_copy)
                other.add_text(html.escape(self.tr('On this computer it is in {observation}').format(
                    observation=self._held_copy_observation(held_copy))))
                card.add_text(html.escape(self.tr('Moved here in the cloud')))
                options = [('move_here', self.tr('Move it here on this computer too')),
                           ('keep_cloud', self.tr('Do not move it on this computer'))]
            else:
                other = self._empty_side(self.tr('Not on this computer'))
            self._add_one_sided(
                f"image:cloud:{remote.get('cloud_id') or ''}",
                {'kind': 'image', 'side': 'cloud_only', 'identity': str(remote.get('cloud_id') or ''),
                 'local_id': remote.get('local_id'), 'cloud_id': remote.get('cloud_id'),
                 'held_image_id': (held_copy or {}).get('local_id'), 'required': True},
                card, options, label, other, hint, tooltip)
        if reasons:
            self._add_reasons(reasons)
        measurements = pair.get(
            'measurement_pairs' if self._show_matching_action.isChecked() else 'measurement_conflicts') or []
        for comparison in measurements:
            self._add_measurement(comparison, pair, label)

    def _add_one_sided(self, key: str, spec: dict, card: SideCard, options: list[tuple[str, str]],
                       label: str, other: QWidget, hint: str, tooltip: str) -> None:
        """Something only ``card``'s side has, with what can be done about it."""
        choices = [(value, card.add_action_choice(text), card) for value, text in options]
        sides = (card, other) if card.side == 'local' else (other, card)
        self._add_choice(key, spec, choices, self._add_row(label, *sides, hint=hint, tooltip=tooltip))

    def _add_two_sided(self, key: str, spec: dict, label: str, cards: tuple[SideCard, SideCard],
                       hint: str, tooltip: str) -> None:
        """Something the two sides have differently: one of them is kept."""
        names = (self.tr('This computer'), self.tr('Sporely Cloud'))
        choices = [(value, card.add_side_choice(f'{label}: {name}'), card)
                   for value, card, name in zip(('local', 'cloud'), cards, names)]
        local, cloud = cards
        self._add_choice(key, spec, choices, self._add_row(label, local, cloud, hint=hint, tooltip=tooltip))

    def _add_reasons(self, reasons: list) -> None:
        label = QLabel('\n'.join(str(reason) for reason in reasons), self._rows)
        label.setTextFormat(Qt.PlainText)
        label.setObjectName('dimText')
        label.setWordWrap(True)
        self._rows_layout.addWidget(label)

    def _difference(self, text: str, other: str) -> str:
        """A value as HTML, with what the other side does not have marked."""
        if text in {'', '—'}:
            empty = self.tr('Empty')
            return f'<i>{html.escape(empty)}</i>'
        return _difference_html(text, '' if other == '—' else other, _mark_css(self))

    def _last_synced(self, text: str) -> str:
        return self.tr('Last synced: {value}').format(value=text)

    def _held_copy_observation(self, held_copy: dict) -> str:
        """The observation this device's copy is in: its name and date."""
        name = str(held_copy.get('title') or '').strip() or self.tr('another observation')
        date = str(held_copy.get('date') or '').strip()[:10]
        return f'{name} ({date})' if date else name

    def _add_photo_details_row(self, label: str, local: dict, remote: dict, details: list[dict],
                               hint: str, tooltip: str) -> None:
        """A photo is decided whole (owner decision 2026-12-18): every line
        moves to the chosen side, and each card says which changes made on
        the other side it replaces."""
        cards = (self._photo_card('local', local), self._photo_card('cloud', remote))
        replaced: dict[str, list[str]] = {'local': [], 'cloud': []}
        unknown = False
        synced = []
        for detail in details:
            field = str(detail.get('field') or '')
            name = self._photo_field_label(field)
            values = [_format_compare_value(field, detail.get(side)) for side in ('local', 'remote')]
            cards[0].add_text(f'{html.escape(name)}: {self._difference(values[0], values[1])}')
            cards[1].add_text(f'{html.escape(name)}: {self._difference(values[1], values[0])}')
            origin = detail.get('change_origin')
            unknown = unknown or origin not in {'local', 'cloud', 'both'}
            if origin in {'cloud', 'both'}:
                replaced['local'].append(name)
            if origin in {'local', 'both'}:
                replaced['cloud'].append(name)
            if detail.get('baseline') is not None:
                synced.append(f"{name}: {_format_compare_value(field, detail.get('baseline'))}")
        if replaced['local']:
            cards[0].add_text(html.escape(self.tr('Replaces changes made in the cloud: {fields}').format(
                fields=', '.join(replaced['local']))), dim=True, name='consequenceDevice')
        if replaced['cloud']:
            cards[1].add_text(html.escape(self.tr('Replaces changes made on this computer: {fields}').format(
                fields=', '.join(replaced['cloud']))), dim=True, name='consequenceCloud')
        if unknown and not hint:
            hint = self.tr('Not known which side changed')
        if synced:
            tooltip = self._last_synced('\n' + '\n'.join(synced)) + '\n\n' + tooltip
        identity = str(local.get('local_id') or remote.get('cloud_id') or '')
        self._add_two_sided(
            f'image_metadata:{identity}',
            {'kind': 'image_metadata', 'identity': identity, 'local_id': local.get('local_id'),
             'cloud_id': remote.get('cloud_id'), 'required': True},
            label, cards, hint, tooltip)

    def _photo_field_label(self, field: str) -> str:
        labels = {
            'sort_order': self.tr('Image order'),
            'image_type': self.tr('Image type'),
            'micro_category': self.tr('Microscope category'),
            'objective_name': self.tr('Microscope objective'),
            'scale_microns_per_pixel': self.tr('Scale'),
            'mount_medium': self.tr('Mount medium'),
            'stain': self.tr('Stain'),
            'sample_type': self.tr('Sample type'),
            'sample_source': self.tr('Sample source'),
            'contrast': self.tr('Contrast method'),
            'notes': self.tr('Notes'),
            'gps_source': self.tr('GPS source'),
            'crop_mode': self.tr('Crop mode'),
        }
        return labels.get(field, field.replace('_', ' ').title())

    # -- fields -----------------------------------------------------------

    def _add_field_rows(self, rows: list[dict]) -> None:
        for row in rows:
            # A bundle (the coordinates, the assessment, the AI selection)
            # resolves as one unit from one side: a single choice on its
            # leader row covers every member.
            if not _is_bundle_leader(row, rows):
                continue
            field = str(row.get('field') or '')
            bundle = row.get('bundle')
            members = [other for other in rows if other.get('bundle') == bundle] if bundle else [row]

            def text(side: str) -> str:
                return _join_present(_format_compare_value(str(other.get('field') or ''), other.get(side))
                                     for other in members)

            label = self.tr('Location (coordinates)') if bundle == 'location' else self._row_label(row)
            hint = ''
            if row.get('dependent_of') == 'identity':
                hint = self.tr('Follows the species, unless you choose')
            elif row.get('dependent_of') == 'point':
                hint = self.tr('Follows the location, unless you choose')
            if row.get('unit'):
                self._choice_units[f'field:{field}'] = str(row['unit'])
            cards = (SideCard('local', self._rows), SideCard('cloud', self._rows))
            cards[0].add_text(self._difference(text('local'), text('remote')))
            cards[1].add_text(self._difference(text('remote'), text('local')))
            if row.get('cleared_with_dependency'):
                # This computer never changed it: with this computer's new
                # taxon or location it is cleared; with the cloud's it keeps
                # this value.
                note = (self.tr("Cleared if this computer's location is chosen")
                        if row.get('dependent_of') == 'point'
                        else self.tr("Cleared if this computer's species is chosen"))
                cards[0].add_text(html.escape(note), dim=True)
            self._add_two_sided(
                f'field:{field}', {'kind': 'field', 'field': field, 'required': True},
                label, cards, hint, self._last_synced(text('baseline')))

    def _row_label(self, row: dict) -> str:
        field = str(row.get('field') or '')
        labels = {
            'red_list_category': self.tr('Red List category'),
            'red_list_categories_json': self.tr('Red List categories by country'),
            'country_code': self.tr('Country'),
            'citation': self.tr('Citation'),
            'author': self.tr('Author'),
            'data_provider': self.tr('Data provider'),
            'source_type': self.tr('Source type'),
            'uncertain': self.tr('Uncertain identification'),
            'unspontaneous': self.tr('Not spontaneous'),
            'determination_method': self.tr('Determination method'),
            'interesting_comment': self.tr('Interesting comment'),
            'spore_data_visibility': self.tr('Spore data visibility'),
            'auto_threshold': self.tr('Automatic threshold'),
            'ai_selected_service': self.tr('AI suggestion: service'),
            'ai_selected_taxon_id': self.tr('AI suggestion: taxon'),
            'ai_selected_scientific_name': self.tr('AI suggestion: name'),
            'ai_selected_probability': self.tr('AI suggestion: probability'),
            'ai_selected_at': self.tr('AI suggestion: time'),
            'habitat_nin2_path': self.tr('Habitat type (NiN)'),
            'habitat_nin2_note': self.tr('Habitat type note'),
            'habitat_substrate_path': self.tr('Substrate'),
            'habitat_substrate_note': self.tr('Substrate note'),
            'habitat_grows_on_note': self.tr('Grows on'),
            'habitat_host_genus': self.tr('Host genus'),
            'habitat_host_species': self.tr('Host species'),
            'habitat_host_common_name': self.tr('Host common name'),
            'artsdata_id': self.tr('Artsobservasjoner ID'),
            'artportalen_id': self.tr('Artportalen ID'),
            'inaturalist_id': self.tr('iNaturalist ID'),
            'mushroomobserver_id': self.tr('Mushroom Observer ID'),
        }
        return labels.get(field) or str(row.get('label') or field.replace('_', ' ').title())

    # -- measurements -----------------------------------------------------

    def _add_measurement(self, comparison: dict, pair: dict, photo: str) -> None:
        status = str(comparison.get('status') or 'values_differ')
        local_id, cloud_id = comparison.get('local_id'), comparison.get('cloud_id')
        identity = str(local_id or cloud_id or '')
        lines = {'local': self._measurement_lines(comparison, 'local'),
                 'cloud': self._measurement_lines(comparison, 'cloud')}

        def card(side: str) -> SideCard:
            image = self._measured_photo(comparison, pair, side)
            made = self._photo_card(side, image) if image else SideCard(side, self._rows)
            for line in lines[side]:
                made.add_text(line)
            made.setToolTip(self._geometry_points(comparison.get('local_values' if side == 'local' else 'remote_values')))
            return made

        spec = {'kind': 'measurement', 'identity': identity, 'local_id': local_id, 'cloud_id': cloud_id,
                'required': True}
        label = self.tr('Measurement')
        hint = photo
        if comparison.get('presentation_differences'):
            hint = self.tr("The rotation in the gallery differs. This computer's is used.")
        tooltip = self.tr('This computer: {local} · Sporely Cloud: {cloud}').format(
            local=local_id or '—', cloud=cloud_id or '—')
        baseline = comparison.get('baseline_values') or {}
        if baseline:
            tooltip = self._last_synced(self._measurement_size(baseline)) + '\n' + tooltip
        if status == 'values_differ':
            self._add_two_sided(f'measurement:{identity}', {**spec, 'side': 'matched'},
                                label, (card('local'), card('cloud')), hint, tooltip)
        elif status == 'local_only':
            self._add_one_sided(
                f'measurement:local:{identity}', {**spec, 'side': 'local_only'}, card('local'),
                [('upload', self.tr('Copy to the cloud')),
                 ('keep_local', self.tr('Leave it only on this computer'))],
                label, self._empty_side(self.tr('Not in the cloud')), hint, tooltip)
        elif status == 'cloud_only':
            deleted_here = bool(comparison.get('deleted_here'))
            self._add_one_sided(
                f'measurement:cloud:{identity}', {**spec, 'side': 'cloud_only', 'deleted_here': deleted_here},
                card('cloud'),
                ([('delete_cloud', self.tr('Delete it in the cloud too'))] if deleted_here else [])
                + [('download', self.tr('Copy to this computer')),
                   ('keep_cloud', self.tr('Leave it only in the cloud'))],
                label,
                self._empty_side(self.tr('Deleted on this computer') if deleted_here
                                 else self.tr('Not on this computer')),
                hint, tooltip)
        else:
            self._add_row(label, card('local'), card('cloud'), hint=hint, tooltip=tooltip)
        if comparison.get('identity_conflict_reasons'):
            self._add_reasons(comparison['identity_conflict_reasons'])

    def _measured_photo(self, comparison: dict, pair: dict, side: str) -> dict | None:
        """The photo this side's measurement is on: the two sides can have it
        on different photos, and it is listed under only one of them."""
        image_key, id_key = ('local', 'local_id') if side == 'local' else ('remote', 'cloud_id')
        owner = str(comparison.get('local_image_id' if side == 'local' else 'cloud_image_id') or '')
        listed = pair.get(image_key)
        if not owner or (listed and str(listed.get(id_key) or '') == owner):
            return listed
        for other in (self._current_detail or {}).get('image_pairs') or []:
            image = other.get(image_key)
            if image and str(image.get(id_key) or '') == owner:
                return image
        return None

    @staticmethod
    def _geometry_points(values: dict | None) -> str:
        """Where the ends of the lines are, in the photo's pixels."""
        points = [((values or {}).get(f'p{n}_x'), (values or {}).get(f'p{n}_y')) for n in range(1, 5)]
        return ' '.join(f'({x if x is not None else "–"}, {y if y is not None else "–"})'
                        for x, y in points if x is not None or y is not None)

    @staticmethod
    def _measurement_size(values: dict) -> str:
        sizes = [_format_measurement_value(field, values.get(field)) for field in ('length_um', 'width_um')]
        return ' × '.join(size for size in sizes if size != '—') or '—'

    def _measurement_lines(self, comparison: dict, side: str) -> list[str]:
        """The size, any other field that differs, and how its lines moved."""
        both = {'local': comparison.get('local_values') or {}, 'cloud': comparison.get('remote_values') or {}}
        values, other = both[side], both['cloud' if side == 'local' else 'local']
        if not values:
            return []
        if not other:
            # The type tells a scale bar from a spore of the same length.
            texts = [self._measurement_size(values), str(values.get('measurement_type') or '')]
            return [html.escape(text) for text in texts if text]
        lines = [f'<b>{self._difference(self._measurement_size(values), self._measurement_size(other))}</b>']
        labels = {
            'gallery_rotation': self.tr('Gallery rotation'),
            'measurement_type': self.tr('Measurement type'),
            'measured_at': self.tr('Measured at'),
            'image_id': self.tr('Photo'),
        }
        fields = [str(field) for field in comparison.get('fields') or []]
        for field in fields:
            if field in {'length_um', 'width_um', 'sync_key'} or re.fullmatch(r'p[1-4]_[xy]', field):
                continue
            name = labels.get(field, field.replace('_', ' ').title())
            lines.append(f'{html.escape(name)}: ' + self._difference(
                _format_measurement_value(field, values.get(field)),
                _format_measurement_value(field, other.get(field))))
        if any(re.fullmatch(r'p[1-4]_[xy]', field) for field in fields):
            lines.append(html.escape(self._geometry_text(str(comparison.get(f'geometry_{side}') or ''))))
            points = [self._geometry_points(both[key]) for key in ('local', 'cloud')]
            if not comparison.get('baseline_values') and points[0] != points[1]:
                # No earlier state says who moved them: show where they are.
                mine, theirs = points if side == 'local' else reversed(points)
                lines.append(self._difference(mine, theirs))
        return lines

    def _geometry_text(self, summary: str) -> str:
        return {
            'Unchanged': self.tr('Lines not moved'),
            'No geometry': self.tr('No lines'),
            'Length axis moved': self.tr('Length line moved'),
            'Width axis moved': self.tr('Width line moved'),
            'Length and width axes moved': self.tr('Both lines moved'),
            'Length axis moved differently': self.tr('Length line moved differently'),
            'Width axis moved differently': self.tr('Width line moved differently'),
            'Length and width axes moved differently': self.tr('Both lines moved differently'),
        }.get(summary, self.tr('The lines are placed differently'))

    def _queue_thumbnail(self, generation: int, card: PhotoThumb) -> None:
        if not card.image:
            return
        side = card.side
        source = str(card.image.get('thumbnail_source') or '')
        identity = card.image.get('local_id') if side == 'local' else card.image.get('cloud_id')
        key = f'{side}:{identity}'
        waiting = self._thumbnail_cards.setdefault(key, [])
        waiting.append(card)
        if key in self._thumbnail_cache:
            self._show_thumbnail(key, [card])
            return
        card.show_loading()
        if len(waiting) > 1:
            return  # shown more than once: one load serves them all
        worker = ConflictThumbnailWorker(generation, key, side, source)
        _retain_worker(worker)
        self._thumbnail_workers.add(worker)
        worker.loaded.connect(self._thumbnail_loaded)
        worker.failed.connect(self._thumbnail_failed)
        worker.finished.connect(lambda worker=worker: self._thumbnail_workers.discard(worker))
        worker.start()

    def _thumbnail_loaded(self, generation: int, key: str, data: QByteArray) -> None:
        self._thumbnail_cache[key] = data
        if self._closing or generation != self._selection_generation:
            return
        self._show_thumbnail(key, self._thumbnail_cards.get(key, []))

    def _show_thumbnail(self, key: str, cards: list[PhotoThumb]) -> None:
        cached = self._thumbnail_cache[key]
        if isinstance(cached, QByteArray):
            photo = _decode_preview(cached)
            cached = self.tr('Unsupported image data') if photo.isNull() else photo
            self._thumbnail_cache[key] = cached
        for card in cards:
            if isinstance(cached, QPixmap):
                card.show_photo(cached)
            else:
                card.show_error(cached)

    def _thumbnail_failed(self, generation: int, key: str, message: str) -> None:
        self._thumbnail_cache[key] = message
        if self._closing or generation != self._selection_generation:
            return
        for card in self._thumbnail_cards.get(key, []):
            card.show_error(message)

    def _configure_actions(self, detail: dict) -> None:
        identity_conflict = (
            bool(detail.get('identity_conflicts'))
            or any(
                comparison.get('status') == 'identity_conflict'
                for comparison in detail.get('measurement_pairs') or []
            )
        )
        unreconstructable_statistics = (
            (detail.get('derived_statistics') or {}).get('status')
            == 'diagnostic_without_measurements'
        )
        presets_enabled = not identity_conflict
        self._keep_local_btn.setEnabled(presets_enabled)
        self._keep_remote_btn.setEnabled(presets_enabled)
        self._merge_action.setEnabled(presets_enabled)
        if identity_conflict:
            self._show_status(self.tr(
                'Photos or measurements are linked in ways that contradict each other, so this cannot be '
                'settled here. Choose “Decide later”.'
            ), 'error')
        elif unreconstructable_statistics:
            self._show_status(self.tr(
                'The spore statistics differ, but the measurements behind them are missing, so this cannot '
                'be settled here. Choose “Decide later”.'
            ), 'error')
        elif (detail.get('derived_statistics') or {}).get('status') == 'recompute_from_measurements':
            self._show_status(self.tr('The spore statistics are calculated again when you apply.'), 'info')
        else:
            self._show_status('', 'info')
        self._update_apply_enabled()

    def _set_resolution_enabled(self, enabled: bool) -> None:
        self._keep_local_btn.setEnabled(enabled)
        self._keep_remote_btn.setEnabled(enabled)
        self._merge_action.setEnabled(enabled)
        self._apply_btn.setEnabled(False)

    def _update_apply_enabled(self) -> None:
        if self._current_detail is None:
            self._apply_btn.setEnabled(False)
            return
        blocked = (
            bool(self._current_detail.get('identity_conflicts'))
            or any(
                comparison.get('status') == 'identity_conflict'
                for comparison in self._current_detail.get('measurement_pairs') or []
            )
            or (self._current_detail.get('derived_statistics') or {}).get('status')
            == 'diagnostic_without_measurements'
        )
        left = sum(
            1 for key, spec in self._choice_specs.items()
            if spec.get('required') and self._selected_choice(key) is None
        )
        self._left_label.setText(
            '' if blocked or not left
            else self.tr('1 choice left') if left == 1
            else self.tr('{count} choices left').format(count=left))
        # A statistics-only review has no chooser: applying recomputes the
        # statistics from the measurements (the status line says so).
        recompute = (self._current_detail.get('derived_statistics') or {}).get('status') \
            == 'recompute_from_measurements'
        self._apply_btn.setEnabled((bool(self._choice_specs) or recompute) and not left and not blocked)

    def _apply_preset(self, preset: str) -> None:
        for key, spec in self._choice_specs.items():
            kind = spec.get('kind')
            side = spec.get('side')
            choice = None
            if preset == 'local':
                if kind in {'field', 'image_metadata'} or side == 'matched':
                    choice = 'local'
                elif side == 'local_only':
                    choice = 'upload'
                elif side == 'cloud_only':
                    choice = 'delete_cloud' if spec.get('deleted_here') else 'keep_cloud'
            elif preset == 'cloud':
                if kind in {'field', 'image_metadata'} or side == 'matched':
                    choice = 'cloud'
                elif side == 'local_only':
                    choice = 'keep_local'
                elif side == 'cloud_only':
                    choice = 'move_here' if spec.get('held_image_id') else 'download'
            elif preset == 'safe':
                if side == 'local_only':
                    choice = 'upload'
                elif side == 'cloud_only':
                    choice = 'move_here' if spec.get('held_image_id') else 'download'
            if choice is not None:
                self._set_choice(key, choice)
            elif preset == 'safe':
                group = self._choice_groups.get(key)
                if group is not None:
                    group.setExclusive(False)
                    for button in group.buttons():
                        button.setChecked(False)
                    group.setExclusive(True)
        self._update_apply_enabled()

    def _build_selected_plan(self) -> dict:
        items = []
        for key, spec in self._choice_specs.items():
            choice = self._selected_choice(key)
            if choice is None:
                continue
            items.append({**spec, 'key': key, 'choice': choice})
        split_measurement_sets = any(
            item.get('kind') == 'measurement'
            and item.get('choice') in {'keep_local', 'keep_cloud'}
            for item in items
        )
        return {
            'items': items,
            'derived_statistics': (
                'recompute_from_measurements'
                if (self._current_detail or {}).get('derived_statistics')
                and not split_measurement_sets
                else 'unchanged'
            ),
            'presentation_policy': {
                'gallery_rotation': 'local_desktop',
                'image_order': 'local_desktop',
            },
            'allow_media_deletion': False,
            # The comparison the user decided on: Apply rebases onto what it
            # showed and refuses if the local row or its reviews changed since.
            'baseline': dict((self._current_detail or {}).get('plan_baseline') or {}),
        }

    def resolved_observation_state(self) -> tuple[dict, dict]:
        """(cloud state now, observation state after the selected field choices)."""
        detail = self._current_detail or {}
        remote = dict(detail.get('remote_observation') or {})
        local = dict(detail.get('local_observation') or {})
        resolved = dict(local)
        resolved.update(remote)
        if 'sharing_scope' not in resolved and 'visibility' in remote:
            resolved['sharing_scope'] = remote.get('visibility')
        def put(field: str, value) -> None:
            resolved[field] = value
            if field in {'visibility', 'sharing_scope'}:
                resolved['sharing_scope'] = value
                resolved['visibility'] = value

        # One-sided changes the plan applies automatically (see
        # the ordinary sync after Apply).
        auto = (detail.get('automatic_decisions') or {}).get('fields') or []
        for entry in auto:
            field = str(entry.get('field') or '')
            action = entry.get('action')
            if not field:
                continue
            if action == 'push_local':
                put(field, entry.get('local'))
            elif action == 'pull_cloud':
                put(field, entry.get('remote'))
            elif action == 'auto_draft_wins':
                side = entry.get('chosen_side') or 'local'
                put(field, entry.get('local') if side == 'local' else entry.get('remote'))
        rows = detail.get('field_rows') or []
        for row in rows:
            field = str(row.get('field') or '')
            # A bundle's members share the leader row's choice.
            choice_field = _bundle_leader_field(row, rows)
            choice = self._selected_choice(f'field:{choice_field}')
            if choice not in {'local', 'cloud'}:
                continue
            put(field, row.get('local') if choice == 'local' else row.get('remote'))
        return remote, resolved

    def _confirm_publish_for_plan(self, conflict: dict) -> bool:
        """Stage 2c publish notice when the resolution makes the observation
        public and not a draft (compared with what the cloud serves now), and
        the spore-public notice when it makes spore data public on an
        observation the cloud already serves publicly."""
        from ui.publish_notice import confirm_publish_if_needed, load_local_facts

        previous, resolved = self.resolved_observation_state()
        local_id = int(conflict.get('local_id') or 0) or None
        if not confirm_publish_if_needed(
            self, previous, resolved,
            lambda: load_local_facts(local_id, resolved),
        ):
            return False
        # Already public on the cloud and the resolution makes spore data
        # public: that also makes attached reference sets public.
        from ui.publish_notice import confirm_spore_public_if_needed, is_public

        if is_public(previous) and not confirm_spore_public_if_needed(
            self,
            # The server serves references only for exactly 'public'; a
            # missing/NULL cloud value is therefore not public.
            dict(resolved, spore_data_visibility=previous.get('spore_data_visibility') or 'unset'),
            resolved.get('spore_data_visibility'),
        ):
            return False
        return True

    def _apply_selected_changes(self) -> None:
        conflict = self._current_conflict()
        if conflict is None or not self._apply_btn.isEnabled():
            return
        if self._apply_worker is not None:
            return  # a second worker cannot start
        if not self._confirm_publish_for_plan(conflict):
            return  # Cancel: nothing applied, choices stay as they were
        # Preserve current selection so failure can restore it.
        self._pending_selection = {
            key: self._selected_choice(key) or '' for key in self._choice_specs
        }
        self._pending_conflict_key = self._key(conflict)
        # Disable Apply and preset controls immediately.  Review-later remains
        # enabled UNTIL the worker actually starts (we disable it just below).
        self._apply_btn.setEnabled(False)
        self._set_resolution_enabled(False)
        self._refresh_action.setEnabled(False)
        self._show_matching_action.setEnabled(False)
        self._review_later_btn.setEnabled(False)
        for group in self._choice_groups.values():
            for button in group.buttons():
                button.setEnabled(False)
        plan = self._build_selected_plan()
        if self._selected_choice('field:location_precision') == 'local':
            plan['precision_confirmed'] = self.resolved_observation_state()[1].get('location_precision')
        # The conflict and plan this Apply is for (the selection may move
        # while it runs).
        self._applying = (self._key(conflict), dict(conflict), plan)
        self._show_status(self.tr('Applying selected changes…'), 'info')
        worker = ConflictPlanApplyWorker(
            local_id=int(conflict.get('local_id') or 0),
            cloud_id=str(conflict.get('cloud_id') or '').strip(),
            plan=plan,
            prepare_images_cb=self._prepare_images_cb,
        )
        worker.succeeded.connect(self._on_apply_succeeded)
        worker.failed.connect(self._on_apply_failed)
        # Retain the worker so it isn't garbage-collected while running; the
        # existing _retain_worker helper wraps its finished signal too.
        _retain_worker(worker)
        self._apply_worker = worker
        self._update_navigation()
        worker.start()

    def _on_apply_succeeded(self, result: dict) -> None:
        self._apply_worker = None
        self._pending_selection = {}
        key, conflict, plan = getattr(self, '_applying', None) or (
            self._key(self._current_conflict() or {}), dict(self._current_conflict() or {}),
            self._build_selected_plan())
        self._applying = None
        self.decisions.append({
            'local_id': int(conflict.get('local_id') or 0),
            'cloud_id': str(conflict.get('cloud_id') or '').strip(),
            'action': 'plan',
            'plan': plan,
            'result': dict(result or {}),
        })
        self.resolved_any = True
        self._show_matching_action.setEnabled(True)
        self._review_later_btn.setEnabled(True)
        self._remove_conflict(key)

    def _on_apply_failed(self, message: str, _unused=None) -> None:
        self._apply_worker = None
        self._show_status(
            self.tr('Apply failed: {message}. Review the plan and try again.').format(
                message=str(message or '')
            ),
            'error',
        )
        # Re-enable controls with the same choices intact.
        for group in self._choice_groups.values():
            for button in group.buttons():
                button.setEnabled(True)
        self._restore_choices(self._pending_selection)
        self._refresh_action.setEnabled(True)
        self._show_matching_action.setEnabled(True)
        self._update_navigation()
        self._review_later_btn.setEnabled(True)
        # Re-run apply-enabling logic; presets stay disabled during failure to
        # discourage overwriting the still-loaded plan without an explicit
        # click.  User can hit presets again manually.
        self._set_resolution_enabled(True)
        self._update_apply_enabled()

    def _remove_conflict(self, key) -> None:
        """Remove the conflict an Apply was for (by its key, not the current
        selection)."""
        rows = [index for index, entry in enumerate(self._conflicts) if self._key(entry) == key]
        if not rows:
            return
        row = rows[0]
        del self._conflicts[row]
        if not self._conflicts:
            self.accept()
        elif row == self._row:
            self._select_row(min(row, len(self._conflicts) - 1))
        else:
            # Another observation is in view: it and its choices stay.
            self._row -= row < self._row
            self._update_navigation()

    def _refresh_current_detail(self) -> None:
        row = self._row
        if row < 0:
            return
        self._detail_cache.pop(self._key(self._conflicts[row]), None)
        self._selection_generation += 1
        self._show_loading()
        self._start_detail_load(row, force=True)

    def _show_status(self, message: str, tone: str) -> None:
        if not message:
            self._status_label.clear()
            self._status_label.hide()
            return
        colors = {'info': '#7aa2ff', 'success': '#4fa66b', 'error': '#c05848'}
        self._status_label.setStyleSheet(f"color: {colors.get(tone, colors['info'])};")
        self._status_label.setText(message)
        self._status_label.show()

    def reject(self) -> None:
        # If an apply worker is running, do not close mid-write.  The worker's
        # writes are already in flight; interrupting synchronously here could
        # leave partial cloud state without a matching local commit.  The
        # ``Decide later`` button is disabled while a worker runs; this guard
        # protects the programmatic path (Escape, window close).
        if self._apply_worker is not None:
            return
        # Review-later semantics: decisions accumulated by SUCCESSFUL applies
        # remain — they've already been committed to cloud.  Only the pending
        # conflicts (not yet applied) are discarded here.
        self._pending_selection = {}
        self._begin_close()
        super().reject()

    def closeEvent(self, event) -> None:
        if self._apply_worker is not None:
            event.ignore()
            return
        self._pending_selection = {}
        self._begin_close()
        super().closeEvent(event)

    def _begin_close(self) -> None:
        self._closing = True
        self._selection_generation += 1
        for worker in tuple(self._detail_workers | self._thumbnail_workers):
            worker.requestInterruption()
        self._detail_workers.clear()
        self._thumbnail_workers.clear()


def _format_measurement_value(field: str, value) -> str:
    if value is None or value == '':
        return '—'
    if field in {'length_um', 'width_um'}:
        try:
            return f'{float(value):.2f} µm'
        except (TypeError, ValueError):
            pass
    if field == 'gallery_rotation':
        try:
            return f'{float(value):g}°'
        except (TypeError, ValueError):
            pass
    return str(value)
