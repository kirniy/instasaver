#!/usr/bin/env python3
"""Build and Apple-sign the ultra-clean `Instasaver.shortcut` for iOS, iPadOS, and macOS.

Uses Apple's native `WFWorkflowImportQuestions` during install (zero iCloud Drive file
permissions, zero folder bookmark prompts, 100% native on iOS 15-26 & macOS):
  - On install, Shortcuts asks once: "Вставьте личный ключ из страницы настройки Instasaver".
  - On run from Share Sheet (Instagram, TikTok, YouTube, X, Threads, Pinterest, Reddit, Safari),
    Quick Actions, Action Button, or Back Tap (falls back to Clipboard when no Share input):
    extracts the first URL, POSTs it to `/api/ingest` with `Authorization: Bearer <token>`,
    and displays the server's confirmation notification while you stay in the current app.

Usage:
  python3 scripts/build_shortcut.py [--base-url https://instasaver.82-38-148-239.sslip.io]
"""
from __future__ import annotations

import argparse
import plistlib
import subprocess
import tempfile
import uuid
from pathlib import Path

DEFAULT_BASE_URL = 'https://instasaver.82-38-148-239.sslip.io'
ICON_COBALT_BLUE = 463140863
ICON_GLYPH_CLOUD = 59714


def _uid() -> str:
    return str(uuid.uuid4()).upper()


def _var_attach(var_name: str) -> dict:
    return {
        'Value': {'Type': 'Variable', 'VariableName': var_name},
        'WFSerializationType': 'WFTextTokenAttachment',
    }


def _output_attach(action_uuid: str, output_name: str) -> dict:
    return {
        'Value': {
            'OutputName': output_name,
            'OutputUUID': action_uuid,
            'Type': 'ActionOutput',
        },
        'WFSerializationType': 'WFTextTokenAttachment',
    }


def _ext_input_attach() -> dict:
    return {
        'Value': {'Type': 'ExtensionInput'},
        'WFSerializationType': 'WFTextTokenAttachment',
    }


def _token_string(prefix: str, var_ref: dict, suffix: str = '') -> dict:
    pos = len(prefix)
    return {
        'Value': {
            'attachmentsByRange': {f'{{{pos}, 1}}': var_ref['Value']},
            'string': f'{prefix}\ufffc{suffix}',
        },
        'WFSerializationType': 'WFTextTokenString',
    }


def _dict_field(items: list[tuple[str, object]]) -> dict:
    wf_items = []
    for k, v in items:
        wf_items.append({
            'WFItemType': 0,  # String
            'WFKey': {'Value': {'string': k}, 'WFSerializationType': 'WFTextTokenString'},
            'WFValue': v if isinstance(v, dict) else {'Value': {'string': str(v)}, 'WFSerializationType': 'WFTextTokenString'},
        })
    return {
        'Value': {'WFDictionaryFieldValueItems': wf_items},
        'WFSerializationType': 'WFDictionaryFieldValue',
    }


def build_shortcut_dict(base_url: str) -> dict:
    ingest_url = base_url.rstrip('/') + '/api/ingest'

    u_token = _uid()
    u_input_text = _uid()
    g_has_input = _uid()
    u_clipboard = _uid()
    u_detect_urls = _uid()
    u_first_url = _uid()
    u_http_post = _uid()
    u_get_msg = _uid()

    actions = [
        # 0. Personal token (configured once via Shortcuts Setup / Import Question)
        {
            'WFWorkflowActionIdentifier': 'is.workflow.actions.gettext',
            'WFWorkflowActionParameters': {
                'UUID': u_token,
                'WFTextActionText': 'PASTE_KEY',
            },
        },
        # 1. Read Share Sheet / Shortcut Input as text
        {
            'WFWorkflowActionIdentifier': 'is.workflow.actions.detect.text',
            'WFWorkflowActionParameters': {
                'UUID': u_input_text,
                'WFInput': _ext_input_attach(),
            },
        },
        # 2. If Shortcut Input has any value -> Payload = InputText; else -> Payload = Clipboard
        {
            'WFWorkflowActionIdentifier': 'is.workflow.actions.conditional',
            'WFWorkflowActionParameters': {
                'GroupingIdentifier': g_has_input,
                'WFCondition': 100,  # Has Any Value
                'WFControlFlowMode': 0,
                'WFInput': {'Type': 'Variable', 'Variable': _output_attach(u_input_text, 'Text')},
            },
        },
        {
            'WFWorkflowActionIdentifier': 'is.workflow.actions.setvariable',
            'WFWorkflowActionParameters': {
                'WFInput': _output_attach(u_input_text, 'Text'),
                'WFVariableName': 'Payload',
            },
        },
        {
            'WFWorkflowActionIdentifier': 'is.workflow.actions.conditional',
            'WFWorkflowActionParameters': {
                'GroupingIdentifier': g_has_input,
                'WFControlFlowMode': 1,  # Otherwise
            },
        },
        {
            'WFWorkflowActionIdentifier': 'is.workflow.actions.getclipboard',
            'WFWorkflowActionParameters': {'UUID': u_clipboard},
        },
        {
            'WFWorkflowActionIdentifier': 'is.workflow.actions.setvariable',
            'WFWorkflowActionParameters': {
                'WFInput': _output_attach(u_clipboard, 'Clipboard'),
                'WFVariableName': 'Payload',
            },
        },
        {
            'WFWorkflowActionIdentifier': 'is.workflow.actions.conditional',
            'WFWorkflowActionParameters': {
                'GroupingIdentifier': g_has_input,
                'WFControlFlowMode': 2,  # End If
            },
        },
        # 3. Extract first URL from Payload
        {
            'WFWorkflowActionIdentifier': 'is.workflow.actions.detect.link',
            'WFWorkflowActionParameters': {
                'UUID': u_detect_urls,
                'WFInput': _var_attach('Payload'),
            },
        },
        {
            'WFWorkflowActionIdentifier': 'is.workflow.actions.getitemfromlist',
            'WFWorkflowActionParameters': {
                'UUID': u_first_url,
                'WFInput': _output_attach(u_detect_urls, 'URLs'),
                'WFItemSpecifier': 'First Item',
            },
        },
        # 4. POST URL straight to Instasaver ingest API (~50 ms response)
        {
            'WFWorkflowActionIdentifier': 'is.workflow.actions.downloadurl',
            'WFWorkflowActionParameters': {
                'UUID': u_http_post,
                'WFHTTPBodyType': 'JSON',
                'WFHTTPHeaders': _dict_field([
                    ('Authorization', _token_string('Bearer ', _output_attach(u_token, 'Text'))),
                    ('Content-Type', 'application/json'),
                ]),
                'WFHTTPMethod': 'POST',
                'WFJSONValues': _dict_field([
                    ('url', _token_string('', _output_attach(u_first_url, 'Item from List'))),
                    ('source', 'apple_shortcut'),
                ]),
                'WFURL': ingest_url,
                'ShowHeaders': True,
            },
        },
        # 5. Show server confirmation message as a native notification
        {
            'WFWorkflowActionIdentifier': 'is.workflow.actions.getvalueforkey',
            'WFWorkflowActionParameters': {
                'UUID': u_get_msg,
                'WFDictionaryKey': 'message',
                'WFInput': _output_attach(u_http_post, 'Contents of URL'),
            },
        },
        {
            'WFWorkflowActionIdentifier': 'is.workflow.actions.notification',
            'WFWorkflowActionParameters': {
                'WFNotificationActionBody': _token_string('', _output_attach(u_get_msg, 'Dictionary Value')),
                'WFNotificationActionSound': False,
                'WFNotificationActionTitle': 'Instasaver',
            },
        },
    ]

    return {
        'WFWorkflowActions': actions,
        'WFWorkflowClientVersion': '2612.0.4',
        'WFWorkflowHasOutputFallback': False,
        'WFWorkflowHasShortcutInputVariables': True,
        'WFWorkflowIcon': {
            'WFWorkflowIconGlyphNumber': ICON_GLYPH_CLOUD,
            'WFWorkflowIconStartColor': ICON_COBALT_BLUE,
        },
        'WFWorkflowImportQuestions': [],
        'WFWorkflowInputContentItemClasses': [
            'WFURLContentItem',
            'WFSafariWebPageContentItem',
            'WFStringContentItem',
            'WFRichTextContentItem',
        ],
        'WFWorkflowMinimumClientVersion': 900,
        'WFWorkflowMinimumClientVersionString': '900',
        'WFWorkflowOutputContentItemClasses': [],
        'WFWorkflowQuickActionSurfaces': ['Finder', 'ServicesMenu'],
        'WFWorkflowTypes': ['ActionExtension', 'NCWidget', 'QuickActions'],
    }


def main() -> None:
    parser = argparse.ArgumentParser(description='Build and Apple-sign Instasaver.shortcut')
    parser.add_argument('--base-url', default=DEFAULT_BASE_URL)
    parser.add_argument('--out', default='assets/Instasaver.shortcut')
    args = parser.parse_args()

    out_path = Path(args.out).resolve()
    out_path.parent.mkdir(parents=True, exist_ok=True)

    workflow = build_shortcut_dict(args.base_url)
    with tempfile.TemporaryDirectory() as td:
        unsigned = Path(td) / 'Instasaver.unsigned.shortcut'
        with unsigned.open('wb') as fh:
            plistlib.dump(workflow, fh, fmt=plistlib.FMT_BINARY)
        subprocess.run(
            ['/usr/bin/shortcuts', 'sign', '--mode', 'anyone', '--input', str(unsigned), '--output', str(out_path)],
            check=True,
        )
    out_path.chmod(0o644)
    print(f'Signed shortcut written to {out_path} ({out_path.stat().st_size} bytes) -> {args.base_url}/api/ingest')


if __name__ == '__main__':
    main()
