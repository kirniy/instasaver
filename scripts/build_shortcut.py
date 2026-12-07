#!/usr/bin/env python3
"""Build and Apple-sign the ultra-clean `Instasaver.shortcut` for iOS, iPadOS, and macOS.

Passes Shortcut Input directly to `Get URLs from Input` (never coercing URL objects through
`detect.text`, which breaks TikTok/Instagram Share Sheet URLs), falling back to Clipboard URLs
when invoked via Action Button, Back Tap, or Spotlight.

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
    u_share_urls = _uid()
    g_has_url = _uid()
    u_first_share = _uid()
    u_clipboard = _uid()
    u_clip_urls = _uid()
    u_first_clip = _uid()
    u_http_post = _uid()
    u_get_msg = _uid()

    actions = [
        # 0. Personal token (configured once during install via Shortcuts Setup / Import Question)
        {
            'WFWorkflowActionIdentifier': 'is.workflow.actions.gettext',
            'WFWorkflowActionParameters': {
                'UUID': u_token,
                'WFTextActionText': 'PASTE_KEY',
            },
        },
        # 1. Extract URLs DIRECTLY from Shortcut Input (WFTextTokenString binds the blue Shortcut Input pill!)
        {
            'WFWorkflowActionIdentifier': 'is.workflow.actions.detect.link',
            'WFWorkflowActionParameters': {
                'UUID': u_share_urls,
                'WFInput': _token_string('', _ext_input_attach()),
            },
        },
        # 2. If Share Sheet provided a URL -> use first URL; else -> extract first URL from Clipboard
        {
            'WFWorkflowActionIdentifier': 'is.workflow.actions.conditional',
            'WFWorkflowActionParameters': {
                'GroupingIdentifier': g_has_url,
                'WFCondition': 100,  # Has Any Value
                'WFControlFlowMode': 0,
                'WFInput': {'Type': 'Variable', 'Variable': _output_attach(u_share_urls, 'URLs')},
            },
        },
        {
            'WFWorkflowActionIdentifier': 'is.workflow.actions.getitemfromlist',
            'WFWorkflowActionParameters': {
                'UUID': u_first_share,
                'WFInput': _output_attach(u_share_urls, 'URLs'),
                'WFItemSpecifier': 'First Item',
            },
        },
        {
            'WFWorkflowActionIdentifier': 'is.workflow.actions.setvariable',
            'WFWorkflowActionParameters': {
                'WFInput': _output_attach(u_first_share, 'Item from List'),
                'WFVariableName': 'TargetURL',
            },
        },
        {
            'WFWorkflowActionIdentifier': 'is.workflow.actions.conditional',
            'WFWorkflowActionParameters': {
                'GroupingIdentifier': g_has_url,
                'WFControlFlowMode': 1,  # Otherwise
            },
        },
        {
            'WFWorkflowActionIdentifier': 'is.workflow.actions.getclipboard',
            'WFWorkflowActionParameters': {'UUID': u_clipboard},
        },
        {
            'WFWorkflowActionIdentifier': 'is.workflow.actions.detect.link',
            'WFWorkflowActionParameters': {
                'UUID': u_clip_urls,
                'WFInput': _token_string('', _output_attach(u_clipboard, 'Clipboard')),
            },
        },
        {
            'WFWorkflowActionIdentifier': 'is.workflow.actions.getitemfromlist',
            'WFWorkflowActionParameters': {
                'UUID': u_first_clip,
                'WFInput': _output_attach(u_clip_urls, 'URLs'),
                'WFItemSpecifier': 'First Item',
            },
        },
        {
            'WFWorkflowActionIdentifier': 'is.workflow.actions.setvariable',
            'WFWorkflowActionParameters': {
                'WFInput': _output_attach(u_first_clip, 'Item from List'),
                'WFVariableName': 'TargetURL',
            },
        },
        {
            'WFWorkflowActionIdentifier': 'is.workflow.actions.conditional',
            'WFWorkflowActionParameters': {
                'GroupingIdentifier': g_has_url,
                'WFControlFlowMode': 2,  # End If
            },
        },
        # 3. POST TargetURL straight to Instasaver ingest API (~50 ms response)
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
                    ('url', _token_string('', _var_attach('TargetURL'))),
                    ('source', 'apple_shortcut'),
                ]),
                'WFURL': ingest_url,
                'ShowHeaders': True,
            },
        },
        # 4. Show server confirmation message as a native notification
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
            'WFArticleContentItem',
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
