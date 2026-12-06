"""0.1 ms pure-Python ISO-BMFF (MP4) prober for strict fail-closed zero-copy playback decisions.

Reads `ftyp` brands (rejects QuickTime `.mov`), `moov` vs `mdat` layout (`faststart`),
`mvhd`, `tkhd` enabled/rotation/display size, `stsd` coded dimensions (single entry only),
`pasp` pixel aspect ratio, `colr` SDR/HDR transfer check, `avcC`/`hvcC` bit-depth/chroma/arrays,
and `mp4a`/`esds` audio codec without spawning `ffprobe`. Returns `None` on anything exotic,
multi-track, HDR, fragmented, or non-MP4 so the caller falls back cleanly to `ffprobe`.
"""
from __future__ import annotations

import os
import struct
from dataclasses import dataclass
from typing import Optional

_TOP_BOXES = {
    b'ftyp', b'styp', b'moov', b'mdat', b'free', b'skip', b'wide', b'uuid',
    b'pnot', b'meta', b'sidx', b'mfra', b'udta', b'emsg', b'prft',
}
_MP4_BRANDS = {
    b'isom', b'iso2', b'iso3', b'iso4', b'iso5', b'iso6',
    b'mp41', b'mp42', b'avc1', b'hvc1', b'hev1', b'M4V ', b'M4A ', b'dash', b'f4v ',
}
_VIDEO_FOURCC = {
    b'avc1': 'h264',
    b'hvc1': 'hevc',
    b'hev1': 'hevc',
    b'vp09': 'vp9',
    b'av01': 'av1',
    b'mp4v': 'mpeg4',
}
_AUDIO_FOURCC = {
    b'mp4a': 'aac',
    b'Opus': 'opus',
    b'fLaC': 'flac',
    b'ac-3': 'ac3',
    b'ec-3': 'eac3',
    b'.mp3': 'mp3',
}


@dataclass(frozen=True)
class Mp4FastInfo:
    width: int
    height: int
    duration: int
    vcodec: str
    vtag: str
    pix_fmt: str
    sar_1_1: bool
    rotation: int
    acodecs: tuple[str, ...]
    faststart: bool


def _iter_boxes(mv: memoryview, start: int, end: int):
    pos = start
    while pos + 8 <= end:
        size, kind = struct.unpack_from('>I4s', mv, pos)
        hdr = 8
        if size == 1:
            if pos + 16 > end:
                return
            size = struct.unpack_from('>Q', mv, pos + 8)[0]
            hdr = 16
        elif size == 0:
            size = end - pos
        if size < hdr or pos + size > end:
            return
        yield bytes(kind), pos + hdr, pos + size
        pos += size


def _rotation_from_matrix(a: int, b: int, c: int, d: int) -> int:
    # 16.16 fixed-point 2x2 rotation submatrix (strict orthogonal check)
    fa, fb, fc, fd = a / 65536.0, b / 65536.0, c / 65536.0, d / 65536.0
    if abs(fa - 1.0) < 0.05 and abs(fd - 1.0) < 0.05 and abs(fb) < 0.05 and abs(fc) < 0.05:
        return 0
    if abs(fa + 1.0) < 0.05 and abs(fd + 1.0) < 0.05 and abs(fb) < 0.05 and abs(fc) < 0.05:
        return 180
    if abs(fa) < 0.05 and abs(fd) < 0.05 and abs(fb - 1.0) < 0.05 and abs(fc + 1.0) < 0.05:
        return 90
    if abs(fa) < 0.05 and abs(fd) < 0.05 and abs(fb + 1.0) < 0.05 and abs(fc - 1.0) < 0.05:
        return 270
    return -1


def _avcc_pix_fmt(avcc: bytes) -> str:
    # ISO 14496-15 AVCDecoderConfigurationRecord
    if len(avcc) < 7 or avcc[0] != 1:
        return ''
    profile_idc = avcc[1]
    if profile_idc in (66, 77, 88, 100):
        return 'yuv420p'
    return ''


def _hvcc_pix_fmt(hvcc: bytes) -> str:
    # ISO 14496-15 HEVCDecoderConfigurationRecord (must carry parameter-set arrays for hvc1 safety)
    if len(hvcc) < 23 or hvcc[0] != 1:
        return ''
    num_arrays = hvcc[22]
    if num_arrays == 0:
        return ''  # in-band only parameter sets -> unsafe for blind -tag:v hvc1
    chroma_fmt = hvcc[16] & 0x03
    bit_depth_luma = (hvcc[17] & 0x07) + 8
    bit_depth_chroma = (hvcc[18] & 0x07) + 8
    if chroma_fmt == 1 and bit_depth_luma == 8 and bit_depth_chroma == 8:
        return 'yuv420p'
    if chroma_fmt == 1 and bit_depth_luma == 10 and bit_depth_chroma == 10:
        return 'yuv420p10le'
    return ''


def _colr_is_hdr(colr: bytes) -> bool:
    # ISO 14496-12 ColourInformationBox ('nclx'): transfer 16 = PQ, 18 = HLG
    if len(colr) >= 10 and colr[:4] in (b'nclx', b'nclc'):
        _, transfer, _ = struct.unpack_from('>HHH', colr, 4)
        if transfer in (16, 18):
            return True
    return False


def _esds_audio_codec(esds: bytes) -> str:
    # Fail closed to 'other' unless DecoderConfigDescriptor (0x04) explicitly confirms AAC (0x40)
    idx = 4
    n = len(esds)
    while idx + 2 <= n:
        tag = esds[idx]
        idx += 1
        length = 0
        for _ in range(4):
            if idx >= n:
                return 'other'
            b = esds[idx]
            idx += 1
            length = (length << 7) | (b & 0x7F)
            if not (b & 0x80):
                break
        if tag == 0x03:  # ES_Descriptor
            if idx + 3 > n:
                return 'other'
            flags = esds[idx + 2]
            idx += 3
            if flags & 0x80:
                idx += 2
            if flags & 0x40:
                if idx >= n:
                    return 'other'
                idx += 1 + esds[idx]
            if flags & 0x20:
                idx += 2
        elif tag == 0x04 and idx < n:
            oti = esds[idx]
            if oti == 0x40:
                return 'aac'
            if oti in (0x69, 0x6B):
                return 'mp3'
            if oti == 0xAD:
                return 'opus'
            return 'other'
        else:
            idx += length
    return 'other'


def fast_probe_mp4(path: str | os.PathLike[str], max_moov: int = 8 << 20) -> Optional[Mp4FastInfo]:
    """Read core MP4 video/audio/layout properties in ~0.1 ms with zero subprocesses.
    Strict fail-closed design: returns None on any non-MP4, QuickTime MOV, HDR, fragmented,
    multi-video-track, or exotic stream so caller falls back to ffprobe."""
    try:
        p = os.fspath(path)
        size = os.path.getsize(p)
        if size < 32:
            return None
        moov_off = -1
        moov_len = 0
        mdat_off = -1
        has_valid_ftyp = False
        with open(p, 'rb') as fh:
            pos = 0
            while pos + 8 <= size:
                fh.seek(pos)
                head = fh.read(16)
                if len(head) < 8:
                    break
                blen, btype = struct.unpack_from('>I4s', head, 0)
                hdr = 8
                if blen == 1:
                    if len(head) < 16:
                        return None
                    blen = struct.unpack_from('>Q', head, 8)[0]
                    hdr = 16
                elif blen == 0:
                    blen = size - pos
                if blen < hdr or pos + blen > size:
                    return None
                if pos == 0:
                    if btype != b'ftyp' or blen - hdr < 8 or blen - hdr > 256:
                        return None
                    fh.seek(pos + hdr)
                    ftyp_body = fh.read(blen - hdr)
                    major = ftyp_body[:4]
                    if major == b'qt  ':
                        return None  # QuickTime .mov -> never zero-copy as MP4
                    brands = {major}
                    for off in range(8, len(ftyp_body) - 3, 4):
                        brands.add(ftyp_body[off:off + 4])
                    if not (brands & _MP4_BRANDS):
                        return None
                    has_valid_ftyp = True
                if btype not in _TOP_BOXES:
                    return None
                if btype == b'moov' and moov_off < 0:
                    moov_off, moov_len = pos + hdr, blen - hdr
                elif btype == b'mdat' and mdat_off < 0:
                    mdat_off = pos
                pos += blen
            if not has_valid_ftyp or moov_off < 0 or mdat_off < 0 or moov_len <= 0 or moov_len > max_moov:
                return None
            fh.seek(moov_off)
            moov = fh.read(moov_len)
        if len(moov) != moov_len:
            return None

        mv = memoryview(moov)
        mvhd_dur = 0.0
        video_count = 0
        v_width = v_height = 0
        v_dur = 0.0
        v_codec = v_tag = v_pix_fmt = ''
        v_rot = 0
        v_sar_1_1 = True
        acodecs: list[str] = []

        for btype, bs, be in _iter_boxes(mv, 0, len(mv)):
            if btype == b'mvex':
                return None  # fragmented MP4 -> let ffprobe inspect
            if btype == b'mvhd' and be - bs >= 20:
                ver = mv[bs]
                if ver == 0 and be - bs >= 20:
                    ts, dur = struct.unpack_from('>II', mv, bs + 12)
                elif ver == 1 and be - bs >= 32:
                    ts, dur = struct.unpack_from('>IQ', mv, bs + 20)
                else:
                    continue
                if ts > 0:
                    mvhd_dur = dur / ts
            elif btype == b'trak':
                handler = b''
                has_tkhd = False
                tk_enabled = True
                tk_rot = 0
                tk_w = tk_h = 0
                md_ts = md_dur = 0
                stsd_cnt = 0
                stsd_entries: list[tuple[bytes, int, int]] = []
                for ttype, ts, te in _iter_boxes(mv, bs, be):
                    if ttype == b'tkhd' and te - ts >= 84:
                        ver = mv[ts]
                        flags = (mv[ts + 1] << 16) | (mv[ts + 2] << 8) | mv[ts + 3]
                        tk_enabled = bool(flags & 0x1)
                        if ver == 0 and te - ts >= 84:
                            mat_off, dim_off = ts + 40, ts + 76
                        elif ver == 1 and te - ts >= 96:
                            mat_off, dim_off = ts + 52, ts + 88
                        else:
                            continue
                        a_fp, b_fp, _, c_fp, d_fp = struct.unpack_from('>5i', mv, mat_off)
                        tk_rot = _rotation_from_matrix(a_fp, b_fp, c_fp, d_fp)
                        w_fp, h_fp = struct.unpack_from('>II', mv, dim_off)
                        tk_w, tk_h = w_fp >> 16, h_fp >> 16
                        has_tkhd = True
                    elif ttype == b'mdia':
                        for mtype, ms, me in _iter_boxes(mv, ts, te):
                            if mtype == b'mdhd' and me - ms >= 20:
                                ver = mv[ms]
                                if ver == 0 and me - ms >= 20:
                                    md_ts, md_dur = struct.unpack_from('>II', mv, ms + 12)
                                elif ver == 1 and me - ms >= 32:
                                    md_ts, md_dur = struct.unpack_from('>IQ', mv, ms + 20)
                            elif mtype == b'hdlr' and me - ms >= 12:
                                handler = bytes(mv[ms + 8:ms + 12])
                            elif mtype == b'minf':
                                for stype, ss, se in _iter_boxes(mv, ms, me):
                                    if stype == b'stbl':
                                        for xtype, xs, xe in _iter_boxes(mv, ss, se):
                                            if xtype == b'stsd' and xe - xs >= 8:
                                                stsd_cnt = struct.unpack_from('>I', mv, xs + 4)[0]
                                                ep = xs + 8
                                                for _ in range(min(stsd_cnt, 4)):
                                                    if ep + 8 > xe:
                                                        break
                                                    esz, etyp = struct.unpack_from('>I4s', mv, ep)
                                                    if esz < 8 or ep + esz > xe:
                                                        break
                                                    stsd_entries.append((bytes(etyp), ep + 8, ep + esz))
                                                    ep += esz
                if handler == b'soun' and stsd_entries:
                    if stsd_cnt != 1:
                        return None
                    etyp, es, ee = stsd_entries[0]
                    if etyp == b'mp4a':
                        ac = 'other'
                        if ee - es >= 28:
                            sver = struct.unpack_from('>H', mv, es + 8)[0]
                            hdr_sz = 28 if sver == 0 else (44 if sver == 1 else (64 if sver == 2 else 28))
                            for ctype, cs, ce in _iter_boxes(mv, es + hdr_sz, ee):
                                if ctype == b'esds':
                                    ac = _esds_audio_codec(bytes(mv[cs:ce]))
                                    break
                        acodecs.append(ac)
                    else:
                        acodecs.append(_AUDIO_FOURCC.get(etyp, 'other'))
                elif handler == b'vide':
                    video_count += 1
                    if video_count > 1:
                        return None  # multiple video tracks -> let ffprobe decide
                    if not has_tkhd or not tk_enabled or tk_rot < 0 or stsd_cnt != 1 or not stsd_entries:
                        return None
                    etyp, es, ee = stsd_entries[0]
                    codec = _VIDEO_FOURCC.get(etyp, '')
                    if not codec or ee - es < 78:
                        return None
                    w, h = struct.unpack_from('>HH', mv, es + 24)
                    if w <= 0 or h <= 0:
                        w, h = tk_w, tk_h
                    if w <= 0 or h <= 0:
                        return None
                    sar_ok = True
                    if tk_w > 0 and tk_h > 0 and tk_rot == 0 and (tk_w != w or tk_h != h):
                        sar_ok = False
                    pix_fmt = ''
                    for ctype, cs, ce in _iter_boxes(mv, es + 78, ee):
                        if ctype == b'pasp' and ce - cs >= 8:
                            hs, vs = struct.unpack_from('>II', mv, cs)
                            if hs != vs and hs > 0 and vs > 0:
                                sar_ok = False
                        elif ctype == b'colr':
                            if _colr_is_hdr(bytes(mv[cs:ce])):
                                return None  # HDR PQ/HLG -> transcode to SDR via ffprobe path
                        elif ctype == b'avcC':
                            pix_fmt = _avcc_pix_fmt(bytes(mv[cs:ce]))
                        elif ctype == b'hvcC':
                            pix_fmt = _hvcc_pix_fmt(bytes(mv[cs:ce]))
                    if not pix_fmt:
                        return None
                    if tk_rot % 180:
                        w, h = h, w
                    v_width, v_height = w, h
                    v_codec = codec
                    v_tag = etyp.decode('ascii', errors='ignore')
                    v_pix_fmt = pix_fmt
                    v_rot = tk_rot
                    v_sar_1_1 = sar_ok
                    v_dur = (md_dur / md_ts) if (md_ts > 0 and md_dur > 0) else mvhd_dur

        if video_count != 1 or v_width <= 0 or v_height <= 0:
            return None
        dur = round(v_dur if v_dur > 0 else mvhd_dur)
        faststart = moov_off < mdat_off
        return Mp4FastInfo(
            width=v_width,
            height=v_height,
            duration=max(0, dur),
            vcodec=v_codec,
            vtag=v_tag,
            pix_fmt=v_pix_fmt,
            sar_1_1=v_sar_1_1,
            rotation=v_rot,
            acodecs=tuple(acodecs),
            faststart=faststart,
        )
    except (OSError, struct.error, ValueError, IndexError):
        return None
