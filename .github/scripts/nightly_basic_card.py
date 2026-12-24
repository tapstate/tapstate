"""Read same-attempt Basic test reports and build the Feishu group card."""

from collections import Counter
from datetime import date, datetime

import nightly_chain as chain


# Feishu group copy uses Python Unicode escapes so tracked source stays ASCII.
TITLE = 'Tapstate Nightly \u57fa\u51c6\u6d4b\u8bd5'
PASSED = '\u901a\u8fc7'
FAILED = '\u5931\u8d25'
SKIPPED = '\u8df3\u8fc7'
CATEGORY = '\u7528\u4f8b\u5206\u7c7b'
REGRESSION = '\u5e38\u89c4\u56de\u5f52'
INTEGRATION = '\u96c6\u6210\u56de\u5f52'
CONNECTOR = '\u771f\u5b9e\u8fde\u63a5\u5668'
MONTH = '\u6708'
DAY = '\u65e5'
COMPLETED = '\u5b8c\u6210\uff08\u5317\u4eac\u65f6\u95f4\uff09'
ELAPSED = '\u81ea\u6279\u6b21\u542f\u52a8\u7ea6 {minutes} \u5206\u949f'
REGRESSION_PARTIAL = '\u56de\u5f52\u7edf\u8ba1\u4e0d\u5168'
CONNECTOR_PARTIAL = '\u8fde\u63a5\u5668\u7edf\u8ba1\u4e0d\u5168'
PARTIAL = '\u4ec5\u7edf\u8ba1\u5df2\u6838\u5b9e\u7684\u7528\u4f8b'
UNAVAILABLE = '\u6682\u65e0\u53ef\u7528\u7684\u7528\u4f8b\u7edf\u8ba1'
NOT_STARTED = ('\u91cd\u8bd5\u8017\u5c3d\uff08\u5171 {generations} \u8f6e\uff09'
               '\uff0cBasic \u6d4b\u8bd5\u672a\u542f\u52a8')
CANCELLED = '\u6267\u884c\u5df2\u53d6\u6d88'
TIMED_OUT = '\u6267\u884c\u8d85\u65f6'
DETAILS = '\u67e5\u770b\u672c\u6b21\u6267\u884c'
CATEGORIES = (('regression', REGRESSION), ('integration', INTEGRATION), ('connector', CONNECTOR))
OUTCOMES = (('passed', PASSED), ('failed', FAILED), ('skipped', SKIPPED))
DOT = ' \u00b7 '


def markdown(content, **style):
    return {'tag': 'markdown', 'content': content, **style}


def card(repo, result, terminal, counts, gaps):
    passed = result['conclusion'] == 'success'
    title = DOT.join((TITLE, PASSED if passed else FAILED))
    slot = date.fromisoformat(result['batch_id'])
    heading = f'{slot.month} {MONTH} {slot.day} {DAY}'
    details = f'https://github.com/{repo}/actions/runs/{result["run_id"]}/attempts/{result["attempt"]}'
    timing = []
    if terminal.get('updated_at'):
        started = datetime.fromisoformat(terminal['run_started_at'].replace('Z', '+00:00'))
        completed = datetime.fromisoformat(terminal['updated_at'].replace('Z', '+00:00'))
        minutes = round((completed - started).total_seconds() / 60)
        timing.append(f'{completed.astimezone(chain.SHANGHAI):%H:%M} {COMPLETED}')
        if minutes >= 0:
            timing.append(ELAPSED.format(minutes=minutes))
    interruption = {'cancelled': CANCELLED, 'timed_out': TIMED_OUT}.get(result['conclusion'])
    if interruption:
        timing.append(interruption)

    totals = sum(counts.values(), Counter())
    if 'exhausted_generations' in terminal:
        elements = [markdown(DOT.join((heading, NOT_STARTED.format(generations=terminal['exhausted_generations']))))]
    elif counts:
        headline = [heading, PARTIAL] if gaps else [heading]
        headline = DOT.join(headline + [f'{label} **{totals[key]:,}**' for key, label in OUTCOMES])
        columns = [{'name': 'category', 'display_name': CATEGORY, 'width': '40%',
                    'data_type': 'text', 'horizontal_align': 'left'}]
        columns.extend({'name': key, 'display_name': label, 'width': '20%',
                        'data_type': 'text', 'horizontal_align': 'left'} for key, label in OUTCOMES)
        rows = [{'category': label, **{key: f'{counts[category][key]:,}' if category in counts else '-'
                                      for key, _ in OUTCOMES}} for category, label in CATEGORIES]
        table = {'tag': 'table', 'page_size': 3, 'row_height': 'low',
                 'header_style': {'background_style': 'none', 'bold': True, 'text_align': 'left'},
                 'columns': columns, 'rows': rows}
        elements = [markdown(headline), table]
    else:
        elements = [markdown(DOT.join((heading, UNAVAILABLE)))]

    for family, label in (('reactor-regression', REGRESSION_PARTIAL), ('connector', CONNECTOR_PARTIAL)):
        if family in gaps:
            timing.append(f"{label} ({', '.join(sorted(gaps[family]))})")

    if timing:
        elements.append(markdown(DOT.join(timing), text_size='notation'))
    elements.append(markdown(f'[{DETAILS}]({details})'))
    return {'schema': '2.0', 'config': {'width_mode': 'default', 'summary': {'content': title}},
            'header': {'title': {'tag': 'plain_text', 'content': title}, 'template': 'green' if passed else 'red'},
            'body': {'padding': '12px', 'vertical_spacing': '8px', 'elements': elements}}


def readback_text(card):
    """Match the official Feishu CLI's readable card projection."""
    title = card['header']['title']['content']
    lines = [f'<card title="{title}">']
    for element in card['body']['elements']:
        if element['tag'] == 'markdown':
            lines.append(element['content'])
        elif element['tag'] == 'table':
            columns = element['columns']
            lines.append('| ' + ' | '.join(col['display_name'] for col in columns) + ' |')
            lines.append('|' + '------|' * len(columns))
            for row in element['rows']:
                lines.append('| ' + ' | '.join(row[col['name']] for col in columns) + ' |')
    return '\n'.join([*lines, '</card>'])
