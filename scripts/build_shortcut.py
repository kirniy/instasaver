#!/usr/bin/env python3
"""Build and Apple-sign the universal `Instasaver.shortcut` for iOS, iPadOS, and macOS.

Features of the generated Shortcut:
  1. 1-tap pairing: launched via `shortcuts://run-shortcut?name=Instasaver&input=text&text=PAIR:<token>`
     from the bot's personal setup page -> saves `<token>` to iCloud Drive (`Shortcuts/instasaver_token.txt`),
     syncing automatically across iPhone, iPad, and Mac with zero copy-pasting.
  2. Share Sheet / Quick Actions: Share any Instagram, TikTok, YouTube, X, Threads, Pinterest, Reddit,
     or Safari link -> extracts the URL -> POSTs to `/api/ingest` -> shows a native notification while
     keeping you in the current app.
  3. Action Button / Back Tap / Home Screen / Spotlight: if launched without Share Sheet input,
     automatically reads the clipboard and sends the URL.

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
# Apple Shortcuts cobalt blue icon color + download glyph
ICON_COBALT_BLUE = 463140863
ICON_GLYPH_DOWNLOAD = 59761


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

    u_input_text = _uid()
    g_no_input = _uid()
    u_clipboard = _uid()
    g_is_pair = _uid()
    u_replace_pair = _uid()
    u_read_token_file = _uid()
    g_no_token = _uid()
    u_token_text = _uid()
    u_detect_urls = _uid()
    u_first_url = _uid()
    g_no_url = _uid()
    u_http_post = _uid()
    u_get_msg = _uid()
    g_has_msg = _uid()

    actions = [
        # 1. Get Text from Shortcut Input
        {
            'WFWorkflowActionIdentifier': 'is.workflow.actions.detect.text',
            'WFWorkflowActionParameters': {
                'UUID': u_input_text,
                'WFInput': _ext_input_attach(),
            },
        },
        # 2. If Shortcut Input has any value -> Payload = InputText, else -> Payload = Clipboard
        {
            'WFWorkflowActionIdentifier': 'is.workflow.actions.conditional',
            'WFWorkflowActionParameters': {
                'GroupingIdentifier': g_no_input,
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
                'GroupingIdentifier': g_no_input,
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
                'GroupingIdentifier': g_no_input,
                'WFControlFlowMode': 2,  # End If
            },
        },

        # 3. 1-tap pairing branch: If Payload begins with "PAIR:"
        {
            'WFWorkflowActionIdentifier': 'is.workflow.actions.conditional',
            'WFWorkflowActionParameters': {
                'GroupingIdentifier': g_is_pair,
                'WFCondition': 8,  # Begins With
                'WFConditionalActionString': 'PAIR:',
                'WFControlFlowMode': 0,
                'WFInput': {'Type': 'Variable', 'Variable': _var_attach('Payload')},
            },
        },
        {
            'WFWorkflowActionIdentifier': 'is.workflow.actions.text.replace',
            'WFWorkflowActionParameters': {
                'UUID': u_replace_pair,
                'WFInput': _token_string('', _var_attach('Payload')),
                'WFReplaceTextCaseSensitive': True,
                'WFReplaceTextFind': 'PAIR:',
                'WFReplaceTextReplace': '',
            },
        },
        {
            'WFWorkflowActionIdentifier': 'is.workflow.actions.documentpicker.save',
            'WFWorkflowActionParameters': {
                'WFAskWhereToSave': False,
                'WFFileDestinationPath': 'instasaver_token.txt',
                'WFInput': _output_attach(u_replace_pair, 'Updated Text'),
                'WFSaveFileOverwrite': True,
            },
        },
        {
            'WFWorkflowActionIdentifier': 'is.workflow.actions.notification',
            'WFWorkflowActionParameters': {
                'WFNotificationActionBody': 'Подключено к Telegram ✓ Жмите «Поделиться → Instasaver» на любом видео.',
                'WFNotificationActionSound': True,
                'WFNotificationActionTitle': 'Instasaver',
            },
        },
        {
            'WFWorkflowActionIdentifier': 'is.workflow.actions.exit',
            'WFWorkflowActionParameters': {},
        },
        {
            'WFWorkflowActionIdentifier': 'is.workflow.actions.conditional',
            'WFWorkflowActionParameters': {
                'GroupingIdentifier': g_is_pair,
                'WFControlFlowMode': 2,
            },
        },

        # 4. Load personal token from iCloud Drive Shortcuts/instasaver_token.txt
        {
            'WFWorkflowActionIdentifier': 'is.workflow.actions.documentpicker.open',
            'WFWorkflowActionParameters': {
                'UUID': u_read_token_file,
                'WFFileErrorIfNotFound': False,
                'WFGetFilePath': 'instasaver_token.txt',
                'WFShowFilePicker': False,
            },
        },
        {
            'WFWorkflowActionIdentifier': 'is.workflow.actions.conditional',
            'WFWorkflowActionParameters': {
                'GroupingIdentifier': g_no_token,
                'WFCondition': 101,  # Does Not Have Any Value
                'WFControlFlowMode': 0,
                'WFInput': {'Type': 'Variable', 'Variable': _output_attach(u_read_token_file, 'File')},
            },
        },
        {
            'WFWorkflowActionIdentifier': 'is.workflow.actions.notification',
            'WFWorkflowActionParameters': {
                'WFNotificationActionBody': 'Откройте /quick в @instasaver_kirniy_bot и нажмите «Подключить Telegram».',
                'WFNotificationActionSound': True,
                'WFNotificationActionTitle': 'Instasaver',
            },
        },
        {
            'WFWorkflowActionIdentifier': 'is.workflow.actions.exit',
            'WFWorkflowActionParameters': {},
        },
        {
            'WFWorkflowActionIdentifier': 'is.workflow.actions.conditional',
            'WFWorkflowActionParameters': {
                'GroupingIdentifier': g_no_token,
                'WFControlFlowMode': 2,
            },
        },
        {
            'WFWorkflowActionIdentifier': 'is.workflow.actions.detect.text',
            'WFWorkflowActionParameters': {
                'UUID': u_token_text,
                'WFInput': _output_attach(u_read_token_file, 'File'),
            },
        },

        # 5. Extract first URL from Payload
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
        {
            'WFWorkflowActionIdentifier': 'is.workflow.actions.conditional',
            'WFWorkflowActionParameters': {
                'GroupingIdentifier': g_no_url,
                'WFCondition': 101,  # Does Not Have Any Value
                'WFControlFlowMode': 0,
                'WFInput': {'Type': 'Variable', 'Variable': _output_attach(u_first_url, 'Item from List')},
            },
        },
        {
            'WFWorkflowActionIdentifier': 'is.workflow.actions.notification',
            'WFWorkflowActionParameters': {
                'WFNotificationActionBody': 'Ссылка не найдена. Поделитесь постом или скопируйте ссылку.',
                'WFNotificationActionSound': False,
                'WFNotificationActionTitle': 'Instasaver',
            },
        },
        {
            'WFWorkflowActionIdentifier': 'is.workflow.actions.exit',
            'WFWorkflowActionParameters': {},
        },
        {
            'WFWorkflowActionIdentifier': 'is.workflow.actions.conditional',
            'WFWorkflowActionParameters': {
                'GroupingIdentifier': g_no_url,
                'WFControlFlowMode': 2,
            },
        },

        # 6. POST URL straight to Instasaver ingest API (~50 ms response)
        {
            'WFWorkflowActionIdentifier': 'is.workflow.actions.downloadurl',
            'WFWorkflowActionParameters': {
                'UUID': u_http_post,
                'WFHTTPBodyType': 'JSON',
                'WFHTTPHeaders': _dict_field([
                    ('Authorization', _token_string('Bearer ', _output_attach(u_token_text, 'Text'))),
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

        # 7. Show server confirmation message as a native notification
        {
            'WFWorkflowActionIdentifier': 'is.workflow.actions.getvalueforkey',
            'WFWorkflowActionParameters': {
                'UUID': u_get_msg,
                'WFDictionaryKey': 'message',
                'WFInput': _output_attach(u_http_post, 'Contents of URL'),
            },
        },
        {
            'WFWorkflowActionIdentifier': 'is.workflow.actions.conditional',
            'WFWorkflowActionParameters': {
                'GroupingIdentifier': g_has_msg,
                'WFCondition': 100,  # Has Any Value
                'WFControlFlowMode': 0,
                'WFInput': {'Type': 'Variable', 'Variable': _output_attach(u_get_msg, 'Dictionary Value')},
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
        {
            'WFWorkflowActionIdentifier': 'is.workflow.actions.conditional',
            'WFWorkflowActionParameters': {
                'GroupingIdentifier': g_has_msg,
                'WFControlFlowMode': 1,
            },
        },
        {
            'WFWorkflowActionIdentifier': 'is.workflow.actions.notification',
            'WFWorkflowActionParameters': {
                'WFNotificationActionBody': 'Ошибка сервера. Попробуйте ещё раз.',
                'WFNotificationActionSound': False,
                'WFNotificationActionTitle': 'Instasaver',
            },
        },
        {
            'WFWorkflowActionIdentifier': 'is.workflow.actions.conditional',
            'WFWorkflowActionParameters': {
                'GroupingIdentifier': g_has_msg,
                'WFControlFlowMode': 2,
            },
        },
    ]

    return {
        'WFWorkflowActions': actions,
        'WFWorkflowClientVersion': '2612.0.4',
        'WFWorkflowHasOutputFallback': False,
        'WFWorkflowHasShortcutInputVariables': True,
        'WFWorkflowIcon': {
            'WFWorkflowIconGlyphNumber': ICON_GLYPH_DOWNLOAD,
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
    print(f'Signed shortcut written to {out_path} ({out_path.stat().st_size} bytes) -> {args.base_url}/api/ingest')


if __name__ == '__main__':
    main()
