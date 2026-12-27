//! Frame drawing: header, transcript, prompt, and status.

use std::{ops::Range, sync::Arc};

use agent_client_protocol::v2::schema::{ToolCallStatus, ToolKind};
use ratatui::{
    Frame,
    buffer::{Buffer, CellWidth},
    layout::{Alignment, Constraint, Layout, Position, Rect},
    style::{Color, Modifier, Style},
    text::{Line, Span},
    widgets::{
        Block as Panel, BorderType, Clear, Paragraph, Scrollbar, ScrollbarOrientation,
        ScrollbarState,
    },
};
use unicode_segmentation::UnicodeSegmentation;
use unicode_width::UnicodeWidthStr;

use kit_core::events::{GenerationOutcome, SubagentStatus};

use super::{
    app::{
        AgentPart, AgentTreeRow, App, Block, CachedTranscriptBlock, CachedTranscriptImage,
        CachedTranscriptRow, CodeHit, ComposeView, EffortDialog, FilePickerDialog,
        FilePickerStatus, ForkPointDialog, ForkPointFilter, MAX_REWRAP_CACHED_BYTES,
        MAX_REWRAP_CACHED_LINES, ModelDialog, Phase, SessionRename, SessionSetup,
        TaggedTranscriptLine, ToolCall, UserMessage,
    },
    command,
    image::{ImageRuntime, RESERVED_ROWS},
    markdown, theme,
    wrap::{
        LinkedLine, LinkedSpan, RowLinks, spaces, wrap_linked_tagged, wrap_linked_tagged_measured,
        wrap_linked_tagged_owned, wrap_linked_tagged_owned_measured,
    },
};

const SIDE_BY_SIDE_WIDTH: u16 = 108;
const AGENTS_WIDTH: u16 = 46;
const MAX_PROMPT_ROWS: usize = 10;

pub(super) fn native_links_obscured(app: &App) -> bool {
    if !app.elicitations.is_empty() {
        // Forms occupy their own area; no transcript links are covered.
        return false;
    }
    app.model_switch.is_some()
        || app.file_picker.is_some()
        || app.session_dialog.is_some()
        || app.fork_point_dialog.is_some()
        || app.model_dialog.is_some()
        || app.effort_dialog.is_some()
        || !app.command_completions().is_empty()
}
const START_MAX_WIDTH: u16 = 96;
const START_LOGO_ROWS: u16 = 3;
const START_LOGO_GAP: u16 = 2;
const START_PROMPT_CHROME_ROWS: u16 = 4;
const START_MIN_PROMPT_ROWS: u16 = START_PROMPT_CHROME_ROWS + 1;
/// Rows of raw tool output rendered when a card is opened.
const MAX_OUTPUT_ROWS: usize = super::app::MAX_TOOL_OUTPUT_ROWS;

pub fn draw(frame: &mut Frame<'_>, app: &mut App, images: &mut ImageRuntime) {
    images.poll();
    app.elicitations
        .retain(|pending| !pending.reply.is_closed());
    if !app.elicitations.is_empty() {
        // Keep the conversation visible above a bounded question panel. The
        // normal composer stays parked while the form owns keyboard input.
        let area = frame.area();
        let panel_rows = (area.height / 2).min(18);
        let [header, body, panel, status, durability] = Layout::vertical([
            Constraint::Length(u16::from(area.height > 2)),
            Constraint::Min(0),
            Constraint::Length(panel_rows),
            Constraint::Length(1),
            Constraint::Length(u16::from(durability_warning(app).is_some())),
        ])
        .areas(area);
        app.child_back_area = Rect::default();
        app.session_area = draw_header(frame, app, header).unwrap_or_default();
        if let Some(child) = app
            .child_focus
            .as_ref()
            .and_then(|id| app.child_views.get_mut(id))
        {
            draw_body(frame, &mut child.app, images, body);
        } else {
            draw_body(frame, app, images, body);
        }
        if let Some(pending) = app.elicitations.front_mut() {
            pending.form.render_in(frame, panel);
        }
        draw_status(frame, app, status);
        draw_durability_warning(frame, app, durability);
        return;
    }
    app.child_back_area = Rect::default();
    if let Some(id) = app.child_focus.clone()
        && let Some(mut child) = app.child_views.remove(&id)
    {
        draw_child(frame, app, &id, &mut child, images);
        app.child_views.insert(id, child);
        return;
    }
    // Two border columns plus the `›` gutter; the prompt grows as the wrapped
    // text needs more rows, up to the cap.
    let available_start_prompt_rows = frame
        .area()
        .height
        .saturating_sub(START_LOGO_ROWS + START_LOGO_GAP + 1);
    let show_start = frame.area().width >= 20
        && available_start_prompt_rows >= START_MIN_PROMPT_ROWS
        && !app.agents_keyboard_focus
        && app.session_presentation == super::app::SessionPresentation::Welcome
        && app.blocks.is_empty()
        && app.pending_prompts.is_empty()
        && !app.queue_focused
        && !app.show_logs;

    let (prompt_area, prompt_viewport, picker_below) = if show_start {
        let start_width = frame
            .area()
            .width
            .saturating_sub(4)
            .clamp(1, START_MAX_WIDTH);
        let start_prompt_width = start_width.saturating_sub(4).max(1) as usize;
        let (ranges, cursor) = app.editor.row_ranges_with_cursor(start_prompt_width);
        let start_prompt_rows = (ranges.len().clamp(1, MAX_PROMPT_ROWS) as u16
            + START_PROMPT_CHROME_ROWS)
            .min(available_start_prompt_rows);
        app.prompt_width = start_prompt_width;
        let (prompt, viewport) = draw_start(
            frame,
            app,
            start_width,
            start_prompt_rows,
            (start_prompt_width, &ranges, cursor),
        );
        (prompt, viewport, true)
    } else {
        let prompt_width = frame.area().width.saturating_sub(4).max(1) as usize;
        app.prompt_width = prompt_width;
        let (ranges, cursor) = app.editor.row_ranges_with_cursor(prompt_width);
        let prompt_rows = ranges.len().clamp(1, MAX_PROMPT_ROWS) as u16 + 2;
        let logs_rows = if app.show_logs { 9 } else { 0 };
        let narrow = frame.area().width < SIDE_BY_SIDE_WIDTH;
        let pending_rows = dock_rows(app, narrow) as u16;
        let minimum_rows = 1 + 3 + logs_rows + pending_rows + prompt_rows + 1;
        let rainbow_fits = frame.area().height >= minimum_rows.saturating_add(1);
        let header_rows = 1 + u16::from(!app.blocks.is_empty() && rainbow_fits);
        let [header, body, logs, pending, prompt, status] = Layout::vertical([
            Constraint::Length(header_rows),
            Constraint::Min(3),
            Constraint::Length(logs_rows),
            Constraint::Length(pending_rows),
            Constraint::Length(prompt_rows),
            Constraint::Length(1),
        ])
        .areas(frame.area());

        app.session_area = draw_header(frame, app, header).unwrap_or_default();

        draw_body(frame, app, images, body);
        if app.show_logs {
            draw_logs(frame, app, logs);
        }
        draw_dock(frame, app, pending, narrow);
        let viewport = draw_prompt(frame, app, prompt, (prompt_width, &ranges, cursor));
        draw_command_popup(frame, app, prompt);
        draw_status(frame, app, status);
        (prompt, viewport, false)
    };
    if let Some(pending) = &app.model_switch {
        draw_model_switch_dialog(frame, pending);
    } else if let Some(dialog) = &app.file_picker {
        draw_file_picker(
            frame,
            app,
            dialog,
            prompt_area,
            prompt_viewport,
            picker_below,
        );
    } else if app.session_dialog.is_some() {
        draw_session_dialog(frame, app);
    } else if let Some(dialog) = &app.fork_point_dialog {
        draw_fork_point_dialog(frame, app, dialog);
    } else if let Some(dialog) = &app.model_dialog {
        draw_model_dialog(frame, app, dialog);
    } else if let Some(dialog) = &app.effort_dialog {
        draw_effort_dialog(frame, app, dialog);
    }
    if native_links_obscured(app) {
        // Presses on a dialog over the bar belong to the dialog.
        app.transcript_bar = Rect::default();
    }
    // Durability stays visible on the start screen and over session pickers.
    // Pending data belongs to the process, not the currently selected session.
    let area = frame.area();
    draw_durability_warning(
        frame,
        app,
        Rect::new(
            area.x,
            area.bottom().saturating_sub(1),
            area.width,
            u16::from(area.height > 0),
        ),
    );
}

fn durability_warning(app: &App) -> Option<&'static str> {
    if app.storage_exhausted {
        Some(" Storage exhausted: shutting down; unpersisted data is at risk")
    } else if app.storage_pending {
        Some(" Memory-only storage: awaiting disk recovery; data at risk on exit")
    } else {
        None
    }
}

fn draw_durability_warning(frame: &mut Frame<'_>, app: &App, area: Rect) {
    if let Some(warning) = durability_warning(app) {
        frame.render_widget(
            Paragraph::new(warning).style(Style::default().fg(theme::warn_color())),
            area,
        );
    }
}

/// Keep the root roster interactive even when the inspected transcript is empty.
fn child_body_layout(area: Rect) -> (Rect, Rect) {
    if area.width >= SIDE_BY_SIDE_WIDTH {
        let [transcript, agents] =
            Layout::horizontal([Constraint::Min(40), Constraint::Length(AGENTS_WIDTH)]).areas(area);
        (transcript, agents)
    } else {
        // One complete, selectable three-line row plus borders and footer.
        let [transcript, agents] =
            Layout::vertical([Constraint::Min(0), Constraint::Length(6)]).areas(area);
        (transcript, agents)
    }
}

fn selection_copy_hint(command_copy_observed: bool) -> &'static str {
    if command_copy_observed {
        "⌘c copy selection"
    } else {
        "^y copy selection"
    }
}

fn draw_child(
    frame: &mut Frame<'_>,
    root: &mut App,
    id: &str,
    child: &mut super::app::ChildView,
    images: &mut ImageRuntime,
) {
    let app = &mut child.app;
    app.prompt_width = frame.area().width.saturating_sub(4).max(1) as usize;
    let (child_ranges, child_cursor) = app.editor.row_ranges_with_cursor(app.prompt_width);
    let prompt_rows = child_ranges.len().clamp(1, MAX_PROMPT_ROWS) as u16 + 2;
    let [back, title, notice, body, prompt, footer] = Layout::vertical([
        Constraint::Length(1),
        Constraint::Length(1),
        Constraint::Length(2),
        Constraint::Min(0),
        Constraint::Length(prompt_rows),
        Constraint::Length(u16::from(app.selection.is_some())),
    ])
    .areas(frame.area());
    root.child_back_area = Rect {
        width: back.width.min(23),
        ..back
    };
    frame.render_widget(
        Paragraph::new("← Back to main (Esc)").style(theme::accent()),
        back,
    );
    let name = root.agent_name(id).unwrap_or("Subagent");
    frame.render_widget(
        Paragraph::new(format!("{name} · {id} · g{}", child.generation)).style(theme::accent()),
        title,
    );
    frame.render_widget(
        Paragraph::new(child.notice.as_str())
            .style(theme::dim())
            .wrap(ratatui::widgets::Wrap { trim: false }),
        notice,
    );
    let body = draw_notices(frame, app, body);
    let (transcript, agents) = child_body_layout(body);
    draw_transcript(frame, app, images, transcript);
    draw_agents(frame, root, agents);
    if app.selection.is_some() {
        frame.render_widget(
            Paragraph::new(selection_copy_hint(root.command_copy_observed)).style(theme::dim()),
            footer,
        );
    }

    // This is deliberately not the root prompt: no commands, attachments,
    // queue actions, session controls, or idle-message submission affordance.
    let can_steer = app.phase == Phase::Working && child.can_steer;
    let block = Panel::bordered()
        .border_type(BorderType::Rounded)
        .border_style(if can_steer {
            theme::accent()
        } else {
            theme::faint()
        })
        .title(if can_steer {
            " text steer · Enter send "
        } else {
            " text steer unavailable "
        });
    let inner = block.inner(prompt);
    frame.render_widget(block, prompt);
    if can_steer {
        let [gutter, field] =
            Layout::horizontal([Constraint::Length(2), Constraint::Min(1)]).areas(inner);
        frame.render_widget(Paragraph::new("›").style(theme::accent()), gutter);
        let field_width = field.width.max(1) as usize;
        let fallback;
        let (ranges, (cursor_row, cursor_column)) = if field_width == app.prompt_width {
            (child_ranges.as_slice(), child_cursor)
        } else {
            fallback = app.editor.row_ranges_with_cursor(field_width);
            (fallback.0.as_slice(), fallback.1)
        };
        let first = cursor_row.saturating_sub(usize::from(field.height.saturating_sub(1)));
        let input = app.editor.text();
        let lines: Vec<Line<'_>> = ranges
            .iter()
            .skip(first)
            .take(field.height as usize)
            .map(|&(start, end)| Line::from(&input[start..end]))
            .collect();
        frame.render_widget(Paragraph::new(lines), field);
        if !root.agents_keyboard_focus && field.width > 0 && field.height > 0 {
            frame.set_cursor_position(Position::new(
                field.x + (cursor_column as u16).min(field.width - 1),
                field.y + (cursor_row - first) as u16,
            ));
        }
    } else {
        frame.render_widget(
            Paragraph::new("Read-only · Esc returns to main").style(theme::faint()),
            inner,
        );
    }
}

#[derive(Clone, Copy)]
struct PromptViewport {
    field: Rect,
    first_row: usize,
}

struct CompletionPopup<'a> {
    title: &'static str,
    rows: Vec<Line<'a>>,
    selected: Option<usize>,
    footer: Option<Line<'a>>,
    max_rows: usize,
    max_width: u16,
    prefer_below: bool,
}

fn draw_completion_popup(frame: &mut Frame<'_>, anchor: Rect, popup: CompletionPopup<'_>) {
    let outer = frame.area();
    let width = anchor.width.min(popup.max_width);
    let below_y = anchor.y.saturating_add(anchor.height);
    let below_height = outer.bottom().saturating_sub(below_y);
    let above_height = anchor.y.saturating_sub(outer.y);
    let below = popup.prefer_below && below_height >= 3;
    let available = if below { below_height } else { above_height };
    if popup.rows.is_empty() || available < 3 || width < 4 {
        return;
    }
    let footer_rows = u16::from(popup.footer.is_some() && available >= 4);
    let visible = popup
        .rows
        .len()
        .min(popup.max_rows)
        .min(available.saturating_sub(2 + footer_rows) as usize);
    if visible == 0 {
        return;
    }
    let height = visible as u16 + 2 + footer_rows;
    let y = if below {
        below_y
    } else {
        anchor.y.saturating_sub(height)
    };
    let area = Rect::new(
        anchor.x + anchor.width.saturating_sub(width) / 2,
        y,
        width,
        height,
    );
    let panel = Panel::bordered()
        .title(popup.title)
        .border_type(BorderType::Rounded)
        .border_style(theme::accent());
    let inner = panel.inner(area);
    let [list, footer] =
        Layout::vertical([Constraint::Min(0), Constraint::Length(footer_rows)]).areas(inner);
    let selected = popup
        .selected
        .map(|selected| selected.min(popup.rows.len().saturating_sub(1)));
    let first = selected
        .unwrap_or_default()
        .saturating_sub(visible.saturating_sub(1))
        .min(popup.rows.len().saturating_sub(visible));
    let lines = popup
        .rows
        .into_iter()
        .enumerate()
        .skip(first)
        .take(visible)
        .map(|(index, line)| {
            let is_selected = selected == Some(index);
            let mut spans = vec![Span::styled(
                if is_selected { "› " } else { "  " },
                theme::accent(),
            )];
            spans.extend(line.spans);
            let line = Line::from(spans);
            if is_selected {
                line.style(theme::selection())
            } else {
                line
            }
        })
        .collect::<Vec<_>>();
    frame.render_widget(Clear, area);
    frame.render_widget(panel, area);
    frame.render_widget(Paragraph::new(lines), list);
    if footer_rows != 0
        && let Some(footer_line) = popup.footer
    {
        frame.render_widget(Paragraph::new(footer_line), footer);
    }
}

fn draw_file_picker(
    frame: &mut Frame<'_>,
    app: &App,
    dialog: &FilePickerDialog,
    prompt: Rect,
    viewport: PromptViewport,
    prefer_below: bool,
) {
    let Some((row, column)) = app
        .editor
        .display_position(dialog.query_range.start, viewport.field.width as usize)
    else {
        draw_completion_popup(
            frame,
            prompt,
            CompletionPopup {
                title: " files ",
                rows: vec![Line::from(Span::styled(
                    "invalid file picker position",
                    theme::bold(theme::error_color()),
                ))],
                selected: None,
                footer: Some(Line::from("esc close")),
                max_rows: 1,
                max_width: 88,
                prefer_below,
            },
        );
        return;
    };
    let trigger_x = viewport.field.x + u16::try_from(column).unwrap_or(0);
    let max_width = prompt.width.min(88).min(frame.area().width);
    let min_width = max_width.min(24);
    let available_width = frame.area().right().saturating_sub(trigger_x);
    let width = max_width.min(available_width.max(min_width));
    let x = trigger_x.min(frame.area().right().saturating_sub(width));
    let path_width = width.saturating_sub(4) as usize;
    let lines = match dialog.status {
        FilePickerStatus::Loading => {
            vec![Line::from(Span::styled(
                "indexing workspace files…",
                theme::dim(),
            ))]
        }
        FilePickerStatus::Ready if dialog.matches.is_empty() => {
            vec![Line::from(Span::styled("no matching files", theme::dim()))]
        }
        FilePickerStatus::Ready => dialog
            .matches
            .iter()
            .map(|item| {
                let path_style = theme::text();
                let mut spans = Vec::new();
                let mut end = 0;
                let mut used = 0;
                for (index, grapheme) in item.relative_path.grapheme_indices(true) {
                    let width = UnicodeWidthStr::width(grapheme);
                    if used + width > path_width {
                        break;
                    }
                    used += width;
                    end = index + grapheme.len();
                }
                let mut cursor = 0;
                for range in &item.match_byte_offsets {
                    let start = range.start.max(cursor).min(end);
                    let range_end = range.end.max(start).min(end);
                    if cursor < start {
                        spans.push(Span::styled(&item.relative_path[cursor..start], path_style));
                    }
                    if start < range_end {
                        spans.push(Span::styled(
                            &item.relative_path[start..range_end],
                            theme::accent(),
                        ));
                    }
                    cursor = range_end;
                }
                if cursor < end {
                    spans.push(Span::styled(&item.relative_path[cursor..end], path_style));
                }
                Line::from(spans)
            })
            .collect(),
    };
    let y = if row < viewport.first_row {
        if prefer_below {
            prompt.bottom().saturating_sub(1)
        } else {
            prompt.y
        }
    } else {
        let visible_row =
            (row - viewport.first_row).min(viewport.field.height.saturating_sub(1) as usize);
        viewport.field.y + u16::try_from(visible_row).unwrap_or(0)
    };
    let anchor = Rect::new(x, y, width, 1);
    draw_completion_popup(
        frame,
        anchor,
        CompletionPopup {
            title: " files ",
            rows: lines,
            selected: (dialog.status == FilePickerStatus::Ready && !dialog.matches.is_empty())
                .then_some(dialog.selected),
            footer: Some(Line::from(Span::styled(
                "↑/↓ navigate · tab complete · esc close",
                theme::dim(),
            ))),
            max_rows: 19,
            max_width: 88,
            prefer_below,
        },
    );
}

fn model_dialog_viewport(len: usize, selected: usize, height: usize) -> Range<usize> {
    if height == 0 || len == 0 {
        return 0..0;
    }
    let start = selected
        .min(len - 1)
        .saturating_sub(height / 2)
        .min(len.saturating_sub(height));
    start..(start + height).min(len)
}

fn visible_query_tail(query: &str, width: usize) -> &str {
    let mut tail = query;
    while UnicodeWidthStr::width(tail) > width {
        let Some((index, _)) = tail.grapheme_indices(true).nth(1) else {
            return "";
        };
        tail = &tail[index..];
    }
    tail
}

fn draw_fork_point_dialog(frame: &mut Frame<'_>, app: &App, dialog: &ForkPointDialog) {
    let outer = frame.area();
    let width = if outer.width > 20 {
        outer.width.saturating_sub(4).min(88)
    } else {
        outer.width
    };
    let candidates = app.fork_point_candidates(dialog);
    let list_len = candidates.len().max(1);
    let height = outer
        .height
        .min((list_len as u16).saturating_add(4).min(23));
    let area = Rect::new(
        outer.x + outer.width.saturating_sub(width) / 2,
        outer.y + outer.height.saturating_sub(height) / 2,
        width,
        height,
    );
    let panel = Panel::bordered().title(" branch from earlier point ");
    let inner = panel.inner(area);
    let filter_rows = u16::from(inner.height > 1);
    let footer_rows = u16::from(inner.height > filter_rows.saturating_add(1));
    let [filter_bar, list, footer] = Layout::vertical([
        Constraint::Length(filter_rows),
        Constraint::Min(0),
        Constraint::Length(footer_rows),
    ])
    .areas(inner);

    let mode_label = match dialog.filter {
        ForkPointFilter::Prompts => "prompts",
        ForkPointFilter::All => "all points",
    };
    let filter_line = if dialog.query.is_empty() {
        Line::from(vec![
            Span::styled("  view: ", theme::dim()),
            Span::styled(mode_label, theme::accent()),
            Span::styled("  ·  type to filter", theme::faint()),
        ])
    } else {
        Line::from(vec![
            Span::styled("  view: ", theme::dim()),
            Span::styled(mode_label, theme::accent()),
            Span::styled("  ·  filter: ", theme::dim()),
            Span::styled(
                truncate_to_width(
                    &dialog.query,
                    (filter_bar.width as usize).saturating_sub(26).max(4),
                ),
                theme::text(),
            ),
        ])
    };

    let visible = list.height as usize;
    let max_width = list.width as usize;
    let viewport = model_dialog_viewport(candidates.len(), dialog.selected, visible);
    let lines = if candidates.is_empty() {
        vec![Line::from(Span::styled(
            "  no matching branch points",
            theme::dim(),
        ))]
    } else {
        candidates[viewport.clone()]
            .iter()
            .enumerate()
            .map(|(offset, candidate)| {
                let is_selected = dialog
                    .selected_cursor_id
                    .as_deref()
                    .is_some_and(|id| id == candidate.cursor_id)
                    && viewport.start + offset == dialog.selected;
                let cursor = if is_selected { "› " } else { "  " };
                let role_padded = format!("{:<6}", candidate.role);
                let lead = format!("{cursor}{} {role_padded} ", candidate.glyph);
                let lead_width = UnicodeWidthStr::width(lead.as_str());
                let preview = truncate_to_width(
                    &candidate.preview,
                    max_width.saturating_sub(lead_width).max(4),
                );
                let glyph_style = if is_selected {
                    theme::accent()
                } else if candidate.is_failed_tool {
                    Style::default().fg(theme::error_color())
                } else if candidate.role == "prompt" {
                    theme::accent()
                } else {
                    theme::dim()
                };
                let text_style = if is_selected {
                    theme::accent()
                } else {
                    theme::text()
                };
                Line::from(vec![
                    Span::styled(cursor, text_style),
                    Span::styled(format!("{} ", candidate.glyph), glyph_style),
                    Span::styled(format!("{role_padded} "), theme::dim()),
                    Span::styled(preview, text_style),
                ])
            })
            .collect()
    };

    let footer_candidates: &[&str] = &[
        "↑/↓ select · enter branch · tab prompts/all · type filter · esc close",
        "↑/↓ · ↵ branch · tab filter · esc close",
        "↵ branch · tab · esc",
    ];
    let footer_width = footer.width as usize;
    let footer_text = footer_candidates
        .iter()
        .copied()
        .find(|text| UnicodeWidthStr::width(*text) + 2 <= footer_width)
        .unwrap_or(footer_candidates[footer_candidates.len() - 1]);

    frame.render_widget(Clear, area);
    frame.render_widget(panel, area);
    if filter_rows > 0 {
        frame.render_widget(Paragraph::new(filter_line), filter_bar);
    }
    frame.render_widget(Paragraph::new(lines), list);
    if footer_rows > 0 {
        frame.render_widget(
            Paragraph::new(Line::from(Span::styled(
                truncate_to_width(&format!("  {footer_text}"), footer_width),
                theme::faint(),
            ))),
            footer,
        );
    }
}

fn draw_session_dialog(frame: &mut Frame<'_>, app: &App) {
    let outer = frame.area();
    let width = if outer.width > 20 {
        outer.width.saturating_sub(4).min(88)
    } else {
        outer.width
    };
    let rename = app
        .session_dialog
        .as_ref()
        .and_then(|dialog| dialog.rename.as_ref());
    let prompt_rows = u16::from(rename.is_some());
    let selected = app
        .session_dialog
        .as_ref()
        .map_or(0, |dialog| dialog.selected);
    let selected_lineage = if rename.is_none() {
        app.session_choice_rows.get(selected).and_then(|row| {
            if let Some(parent) = row.orphan_parent.as_deref() {
                Some(format!("  ↳ forked from {parent} (not in list)"))
            } else if let Some(parent) = row.unverified_parent.as_deref() {
                Some(format!("  ↳ forked from {parent} (unverified)"))
            } else if let Some(parent) = row.capped_parent.as_deref() {
                Some(format!("  ↳ forked from {parent} (depth {})", row.depth))
            } else if row.depth > 0 {
                app.session_choices
                    .get(selected)
                    .and_then(|entry| entry.forked_from.as_deref())
                    .map(|parent| format!("  ↳ forked from {parent}"))
            } else {
                None
            }
        })
    } else {
        None
    };
    let desired_detail_rows = u16::from(selected_lineage.is_some());
    let height = outer.height.min(
        (app.session_choices.len() as u16)
            .saturating_add(3 + prompt_rows + desired_detail_rows)
            .min(23),
    );
    let area = Rect::new(
        outer.x + outer.width.saturating_sub(width) / 2,
        outer.y + outer.height.saturating_sub(height) / 2,
        width,
        height,
    );
    let panel = Panel::bordered().title(" sessions ");
    let inner = panel.inner(area);
    let footer_rows = u16::from(inner.height > prompt_rows.saturating_add(1));
    let detail_rows = u16::from(
        selected_lineage.is_some()
            && inner.height > prompt_rows.saturating_add(footer_rows).saturating_add(1),
    );
    let [list, detail_area, prompt, footer] = Layout::vertical([
        Constraint::Min(0),
        Constraint::Length(detail_rows),
        Constraint::Length(prompt_rows),
        Constraint::Length(footer_rows),
    ])
    .areas(inner);
    let visible = list.height as usize;
    let max_width = list.width as usize;
    let start = selected
        .saturating_sub(visible / 2)
        .min(app.session_choices.len().saturating_sub(visible));
    let lines = app.session_choices[start..]
        .iter()
        .take(visible)
        .enumerate()
        .map(|(offset, entry)| {
            let row_index = start + offset;
            let is_selected = row_index == selected;
            let row = app.session_choice_rows.get(row_index);
            let prefix = row.map_or("", |r| r.prefix.as_str());
            let parent_badge = row.and_then(|r| {
                r.orphan_parent
                    .as_deref()
                    .or(r.unverified_parent.as_deref())
                    .or(r.capped_parent.as_deref())
            });
            let label = entry
                .title
                .as_deref()
                .or(entry.preview.as_deref())
                .unwrap_or("untitled");
            let detail = entry
                .preview
                .as_deref()
                .filter(|preview| *preview != label)
                .map_or_else(
                    || label.to_string(),
                    |preview| format!("{label} — {preview}"),
                );
            let updated = entry.updated_at_rfc3339();
            let cursor = if is_selected { "› " } else { "  " };
            let text = if prefix.is_empty() && parent_badge.is_none() {
                truncate_to_width(
                    &format!("{cursor}{} · {} · {detail}", &updated[..10], entry.id),
                    max_width,
                )
            } else {
                // Keep session names visible at normal widths even with deep
                // tree prefixes or 23-char session/parent IDs.
                let lead = format!("{cursor}{prefix}{} · ", &updated[..10]);
                let lead_w = UnicodeWidthStr::width(lead.as_str());
                let min_title_w = UnicodeWidthStr::width(label).min(20);
                let badge_min_w = if parent_badge.is_some() { 2 } else { 0 };
                let id_w = UnicodeWidthStr::width(entry.id.as_str());
                let shown_id = if lead_w + id_w + 3 + min_title_w + badge_min_w <= max_width {
                    entry.id.clone()
                } else {
                    let avail_id = max_width
                        .saturating_sub(lead_w + 3 + min_title_w + badge_min_w)
                        .max(8);
                    truncate_to_width(&entry.id, avail_id)
                };
                let base = format!("{lead}{shown_id} · ");
                match parent_badge {
                    Some(parent) => {
                        let with_parent = format!("{base}{detail} (↳ {parent})");
                        if UnicodeWidthStr::width(with_parent.as_str()) <= max_width {
                            with_parent
                        } else {
                            let base_w = UnicodeWidthStr::width(base.as_str());
                            let avail_detail = max_width.saturating_sub(base_w + 2);
                            if avail_detail > 0 {
                                format!("{base}{} ↳", truncate_to_width(&detail, avail_detail))
                            } else {
                                truncate_to_width(&format!("{base}{detail}"), max_width)
                            }
                        }
                    }
                    None => truncate_to_width(&format!("{base}{detail}"), max_width),
                }
            };
            Line::from(Span::styled(
                text,
                if is_selected {
                    theme::accent()
                } else {
                    theme::text()
                },
            ))
        })
        .collect::<Vec<_>>();
    frame.render_widget(Clear, area);
    frame.render_widget(panel, area);
    frame.render_widget(Paragraph::new(lines), list);
    if detail_rows > 0
        && let Some(lineage_line) = selected_lineage
    {
        frame.render_widget(
            Paragraph::new(Span::styled(
                truncate_to_width(&lineage_line, detail_area.width as usize),
                theme::dim(),
            )),
            detail_area,
        );
    }

    let footer_text = match rename {
        Some(SessionRename::Editing(_)) => "enter save · esc cancel",
        Some(SessionRename::ConfirmClear) => "enter clear name · esc cancel",
        Some(SessionRename::Saving | SessionRename::Clearing { .. }) => "saving…",
        None => {
            let candidates: &[&str] = if app.session_picker_fork_on_enter {
                &[
                    "↑/↓ select · enter fork · r rename · esc close",
                    "↑/↓ · ↵ fork · r rename · esc close",
                    "↵ fork · esc close",
                ]
            } else if app.can_fork {
                &[
                    "↑/↓ select · enter resume · f fork · r rename · esc close",
                    "↑/↓ · ↵ resume · f fork · r rename · esc close",
                    "↵ resume · f fork · esc close",
                ]
            } else {
                &[
                    "↑/↓ select · enter resume · r rename · esc close",
                    "↑/↓ · ↵ resume · r rename · esc close",
                    "↵ resume · esc close",
                ]
            };
            let max_width = footer.width as usize;
            candidates
                .iter()
                .copied()
                .find(|candidate| UnicodeWidthStr::width(*candidate) <= max_width)
                .unwrap_or(candidates[candidates.len() - 1])
        }
    };
    frame.render_widget(
        Paragraph::new(Span::styled(footer_text, theme::dim())),
        footer,
    );

    match rename {
        Some(SessionRename::Editing(input)) if prompt.width > 0 => {
            let prefix = "rename: ";
            let prefix_width = UnicodeWidthStr::width(prefix).min(prompt.width as usize);
            let value = visible_query_tail(
                input,
                (prompt.width as usize)
                    .saturating_sub(prefix_width)
                    .saturating_sub(1),
            );
            frame.render_widget(
                Paragraph::new(Line::from(vec![
                    Span::styled(prefix, theme::dim()),
                    Span::styled(value.to_string(), theme::text()),
                ])),
                prompt,
            );
            let column = prefix_width + UnicodeWidthStr::width(value);
            frame.set_cursor_position(Position::new(
                prompt.x
                    + u16::try_from(column)
                        .unwrap_or(u16::MAX)
                        .min(prompt.width.saturating_sub(1)),
                prompt.y,
            ));
        }
        Some(SessionRename::ConfirmClear) => {
            frame.render_widget(
                Paragraph::new(Span::styled("Clear the custom name?", theme::text())),
                prompt,
            );
        }
        _ => {}
    }
}

fn draw_model_switch_dialog(frame: &mut Frame<'_>, pending: &super::app::ModelSwitch) {
    let outer = frame.area();
    let width = outer.width.min(76);
    let height = outer.height.min(12);
    let area = Rect::new(
        outer.x + outer.width.saturating_sub(width) / 2,
        outer.y + outer.height.saturating_sub(height) / 2,
        width,
        height,
    );
    let panel = Panel::bordered().title(" model context warning ");
    let inner = panel.inner(area);
    let mut lines = match &pending.warning {
        Some(warning) => vec![
            Line::from(format!(
                "{} via {}",
                pending.choice.model, pending.choice.provider
            )),
            Line::from(format!(
                "Estimated {} / {} tokens.",
                warning.guarded_tokens, warning.target_window
            )),
            Line::from("At least 80% of the target context is occupied."),
            Line::from("Compact uses the current model before switching."),
            Line::from(""),
        ],
        None => vec![
            Line::from(if pending.cancelling {
                "Cancelling model change…"
            } else {
                "Preparing model change…"
            }),
            Line::from("Esc / Ctrl+C cancels; input is preserved."),
        ],
    };
    if pending.warning.is_some() {
        for (index, label) in ["Continue anyway", "Compact", "Cancel"].iter().enumerate() {
            lines.push(Line::from(Span::styled(
                format!(
                    "{} {label}",
                    if index == pending.selected {
                        "›"
                    } else {
                        " "
                    }
                ),
                if index == pending.selected {
                    theme::accent()
                } else {
                    theme::text()
                },
            )));
        }
        lines.push(Line::from("↑/↓ select · enter confirm · esc cancel"));
    }
    frame.render_widget(Clear, area);
    frame.render_widget(panel, area);
    frame.render_widget(Paragraph::new(lines), inner);
}

fn draw_effort_dialog(frame: &mut Frame<'_>, app: &App, dialog: &EffortDialog) {
    let outer = frame.area();
    let width = outer.width.min(48);
    let height = outer.height.min(
        u16::try_from(app.effort_choices.len())
            .unwrap_or(u16::MAX)
            .saturating_add(3),
    );
    let area = Rect::new(
        outer.x + outer.width.saturating_sub(width) / 2,
        outer.y + outer.height.saturating_sub(height) / 2,
        width,
        height,
    );
    let footer = format!(
        "tab defaults [{}] · enter select · esc close",
        if dialog.save_defaults { "x" } else { " " }
    );
    let panel = Panel::bordered().title(" reasoning effort ");
    let inner = panel.inner(area);
    let footer_rows = u16::from(inner.height > 1);
    let [list, footer_area] =
        Layout::vertical([Constraint::Min(0), Constraint::Length(footer_rows)]).areas(inner);
    let viewport = model_dialog_viewport(
        app.effort_choices.len(),
        dialog.selected,
        list.height as usize,
    );
    let lines = app.effort_choices[viewport.clone()]
        .iter()
        .zip(viewport)
        .map(|(choice, index)| {
            let selected = index == dialog.selected;
            Line::from(Span::styled(
                format!("{}{}", if selected { "› " } else { "  " }, choice.name),
                if selected {
                    theme::accent()
                } else {
                    theme::text()
                },
            ))
        })
        .collect::<Vec<_>>();
    frame.render_widget(Clear, area);
    frame.render_widget(panel, area);
    frame.render_widget(Paragraph::new(lines), list);
    frame.render_widget(
        Paragraph::new(Span::styled(footer, theme::dim())),
        footer_area,
    );
}

/// A model dialog row; signed-out providers start a sign-in when entered.
struct DialogRow<'a> {
    label: &'a str,
    signed_out: bool,
}

fn draw_model_dialog(frame: &mut Frame<'_>, app: &App, dialog: &ModelDialog) {
    let outer = frame.area();
    let width = if outer.width > 20 {
        outer.width.saturating_sub(4).min(72)
    } else {
        outer.width
    };
    let height = if outer.height > 8 {
        outer.height.saturating_sub(4).min(22)
    } else {
        outer.height
    };
    let area = Rect::new(
        outer.x + outer.width.saturating_sub(width) / 2,
        outer.y + outer.height.saturating_sub(height) / 2,
        width,
        height,
    );
    let (rows, title, esc) = match &dialog.provider {
        None => (
            app.selected_model_providers()
                .into_iter()
                .map(|row| DialogRow {
                    label: row.name,
                    signed_out: row.login.is_some(),
                })
                .collect::<Vec<_>>(),
            " provider ".to_owned(),
            "close",
        ),
        Some(provider) => (
            app.selected_model_choices()
                .into_iter()
                .map(|choice| DialogRow {
                    label: &choice.model,
                    signed_out: false,
                })
                .collect(),
            format!(" {provider} · model "),
            "back",
        ),
    };
    let enter = match (&dialog.provider, rows.get(dialog.selected)) {
        (_, None) => "",
        (Some(_), _) => "  ·  enter select",
        (None, Some(row)) if row.signed_out => "  ·  enter sign in",
        (None, _) => "  ·  enter open",
    };
    let footer = format!(
        "tab defaults [{}]{enter}  ·  esc {esc}",
        if dialog.save_defaults { "x" } else { " " }
    );
    let panel = Panel::bordered().title(title);
    let inner = panel.inner(area);
    let footer_rows = u16::from(inner.height >= 3);
    let search_rows = u16::from(inner.height >= 2);
    let [search, list, footer_area] = Layout::vertical([
        Constraint::Length(search_rows),
        Constraint::Min(0),
        Constraint::Length(footer_rows),
    ])
    .areas(inner);
    let visible = list.height as usize;
    let viewport = model_dialog_viewport(rows.len(), dialog.selected, visible);
    let lines = rows[viewport.clone()]
        .iter()
        .zip(viewport)
        .map(|(row, index)| {
            let selected = index == dialog.selected;
            let marker = if selected { "› " } else { "  " };
            // Signed-out providers stay greyed out, keeping the accent when selected.
            let style = match (selected, row.signed_out) {
                (true, false) => theme::accent(),
                (true, true) => theme::accent().add_modifier(Modifier::DIM),
                (false, false) => theme::text(),
                (false, true) => theme::faint(),
            };
            Line::from(Span::styled(format!("{marker}{}", row.label), style))
        })
        .collect::<Vec<_>>();
    // A signed-in provider can have no models when its discovery failed.
    let lines = match (lines.is_empty(), dialog.query.is_empty(), &dialog.provider) {
        (true, true, Some(_)) => vec![Line::from(Span::styled(
            "  no models available; model discovery may have failed",
            theme::dim(),
        ))],
        (true, false, _) => vec![Line::from(Span::styled("  no matches", theme::dim()))],
        _ => lines,
    };
    frame.render_widget(Clear, area);
    frame.render_widget(panel, area);
    let search_prefix = if search.width >= 8 {
        "search: "
    } else {
        "› "
    };
    let prefix_width = UnicodeWidthStr::width(search_prefix).min(search.width as usize);
    let query = visible_query_tail(
        &dialog.query,
        (search.width as usize)
            .saturating_sub(prefix_width)
            .saturating_sub(1),
    );
    frame.render_widget(
        Paragraph::new(Line::from(vec![
            Span::styled(search_prefix, theme::dim()),
            Span::styled(query.to_owned(), theme::text()),
        ])),
        search,
    );
    frame.render_widget(Paragraph::new(lines), list);
    frame.render_widget(
        Paragraph::new(Span::styled(footer, theme::dim())),
        footer_area,
    );
    if search.width > 0 && search.height > 0 {
        let column = prefix_width + UnicodeWidthStr::width(query);
        frame.set_cursor_position(Position::new(
            search.x
                + u16::try_from(column)
                    .unwrap_or(u16::MAX)
                    .min(search.width - 1),
            search.y,
        ));
    }
}

fn cost_label(amount: f64, currency: &str) -> String {
    let prefix = if currency == "USD" {
        "$".to_owned()
    } else {
        format!("{currency} ")
    };
    if amount > 0.0 && amount < 0.0001 {
        format!("{prefix}<0.0001")
    } else {
        format!("{prefix}{amount:.4}")
    }
}

/// Ten-cell context gauge with the automatic compaction threshold marked.
fn gauge_spans(used: u64, size: u64) -> Vec<Span<'static>> {
    const CELLS: usize = 10;
    const COMPACT_AT: usize = 8;
    const FILLED: &str = "▰▰▰▰▰▰▰▰▰▰";
    const EMPTY: &str = "▱▱▱▱▱▱▱▱▱▱";
    const FILLED_BYTES: usize = "▰".len();
    const EMPTY_BYTES: usize = "▱".len();
    let filled = used
        .saturating_mul(CELLS as u64)
        .checked_div(size)
        .unwrap_or(0)
        .min(CELLS as u64) as usize;
    let fill = Style::default().fg(if filled >= COMPACT_AT {
        theme::warn_color()
    } else {
        theme::running_color()
    });
    // Reserve room for the 3–4 gauge spans plus the caller's 3 usage text spans.
    let mut spans = Vec::with_capacity(7);
    let before_filled = filled.min(COMPACT_AT);
    if before_filled > 0 {
        spans.push(Span::styled(&FILLED[..before_filled * FILLED_BYTES], fill));
    }
    let before_empty = COMPACT_AT - before_filled;
    if before_empty > 0 {
        spans.push(Span::styled(
            &EMPTY[..before_empty * EMPTY_BYTES],
            theme::faint(),
        ));
    }
    spans.push(Span::styled("┆", theme::faint()));
    let after_filled = filled.saturating_sub(COMPACT_AT);
    if after_filled > 0 {
        spans.push(Span::styled(&FILLED[..after_filled * FILLED_BYTES], fill));
    }
    let after_empty = (CELLS - COMPACT_AT) - after_filled;
    if after_empty > 0 {
        spans.push(Span::styled(
            &EMPTY[..after_empty * EMPTY_BYTES],
            theme::faint(),
        ));
    }
    spans
}

fn header_field<'a>(priority: u8, spans: Vec<Span<'a>>) -> (u8, Vec<Span<'a>>) {
    (priority, spans)
}

fn fields_width(fields: &[(u8, Vec<Span<'_>>)], sep_width: usize) -> usize {
    let content: usize = fields.iter().map(|(_, field)| spans_width(field)).sum();
    content + fields.len().saturating_sub(1) * sep_width
}

fn extend_joined<'a>(
    target: &mut Vec<Span<'a>>,
    fields: Vec<(u8, Vec<Span<'a>>)>,
    separator: &'static str,
) {
    for (index, (_, field)) in fields.into_iter().enumerate() {
        if index > 0 {
            target.push(Span::styled(separator, theme::faint()));
        }
        target.extend(field);
    }
}

/// Where, then which model, then how much room. Lowest-priority fields drop
/// first rather than clipping a value into something misleading.
fn draw_header(frame: &mut Frame<'_>, app: &App, area: Rect) -> Option<Rect> {
    let root = app.root.file_name().map_or_else(
        || std::borrow::Cow::Owned(app.root.display().to_string()),
        std::ffi::OsStr::to_string_lossy,
    );
    let prefix = vec![
        Span::styled(" kit", theme::bold(theme::accent_color())),
        Span::styled(" ▏ ", theme::faint()),
    ];
    let mut left = vec![header_field(9, vec![Span::styled(root, theme::text())])];
    if let Some(title) = app.session_title() {
        left.push(header_field(
            4,
            vec![
                Span::styled("▸ ", theme::faint()),
                Span::styled(truncate_to_width(&title, 48), theme::text()),
            ],
        ));
    }
    let mut right = Vec::new();
    if app.session_setup.is_none() {
        right.push(header_field(
            6,
            vec![
                Span::styled(app.model.as_str(), theme::text()),
                Span::styled(" · ", theme::faint()),
                Span::styled(app.reasoning_effort.as_str(), theme::dim()),
            ],
        ));
        for (&id, &enabled) in &app.execution_modes {
            if enabled {
                right.push(header_field(7, vec![Span::styled(id, theme::accent())]));
            }
        }
    }
    if let Some(usage) = app.usage {
        let mut spans = gauge_spans(usage.used, usage.size);
        spans.push(Span::styled(
            format!(" {}", percent(usage.used, usage.size)),
            theme::dim(),
        ));
        spans.push(Span::styled(
            format!(" {}", compact(usage.used)),
            theme::text(),
        ));
        spans.push(Span::styled(
            format!("/{}", compact(usage.size)),
            theme::dim(),
        ));
        right.push(header_field(8, spans));
    }
    if let Some(cost) = &app.cost {
        right.push(header_field(
            5,
            vec![Span::styled(
                cost_label(cost.amount, &cost.currency),
                theme::text(),
            )],
        ));
    }
    let session_field = right.len();
    if let Some(id) = &app.session_id {
        right.push(header_field(
            3,
            vec![Span::styled(id.as_str(), theme::dim())],
        ));
    }
    if !app.a2a.is_empty() {
        right.push(header_field(
            0,
            vec![Span::styled(format!("a2a {}", app.a2a), theme::faint())],
        ));
    }

    let prefix_width = spans_width(&prefix);
    while prefix_width + fields_width(&left, 1) + 2 + fields_width(&right, 3) + 1
        > area.width as usize
    {
        let lowest = |fields: &[(u8, Vec<Span<'_>>)]| {
            fields
                .iter()
                .enumerate()
                .min_by_key(|(_, (priority, _))| *priority)
                .map(|(index, (priority, _))| (*priority, index))
        };
        match (lowest(&left), lowest(&right)) {
            (Some((l, li)), Some((r, ri))) => {
                if l <= r {
                    left.remove(li);
                } else {
                    right.remove(ri);
                }
            }
            (Some((_, li)), None) => {
                left.remove(li);
            }
            (None, Some((_, ri))) => {
                right.remove(ri);
            }
            (None, None) => break,
        }
    }
    let left_width = prefix_width + fields_width(&left, 1);
    let right_width = fields_width(&right, 3);
    let gap = (area.width as usize)
        .saturating_sub(left_width + right_width + 1)
        .max(1);
    // The session id is a click target: where it starts is where the fields
    // before it end, if it survived the width fitting.
    let session_area = right
        .get(session_field)
        .filter(|(priority, _)| *priority == 3)
        .map(|(_, field)| {
            let before = left_width
                + gap
                + fields_width(&right[..session_field], 3)
                + if session_field > 0 { 3 } else { 0 };
            Rect::new(
                area.x + u16::try_from(before).unwrap_or(u16::MAX),
                area.y,
                u16::try_from(spans_width(field)).unwrap_or(u16::MAX),
                1,
            )
        });
    let mut spans = prefix;
    extend_joined(&mut spans, left, " ");
    spans.push(Span::raw(spaces(gap)));
    extend_joined(&mut spans, right, " ▏ ");
    let metadata = Rect { height: 1, ..area };
    let buf = frame.buffer_mut();
    buf.set_style(metadata, theme::bar());
    draw_line_truncated(
        buf,
        metadata.x,
        metadata.y,
        theme::bar(),
        &spans,
        metadata.width,
    );

    if area.height > 1 {
        let rainbow = Rect {
            y: area.y + 1,
            height: 1,
            ..area
        };
        draw_rainbow_line(frame.buffer_mut(), rainbow, "━");
    }
    session_area
}

fn draw_start(
    frame: &mut Frame<'_>,
    app: &App,
    width: u16,
    prompt_rows: u16,
    prewrapped: (usize, &[(usize, usize)], (usize, usize)),
) -> (Rect, PromptViewport) {
    let height = START_LOGO_ROWS + START_LOGO_GAP + prompt_rows + 1;
    let area = frame.area();
    let room = Rect {
        height: area.height.saturating_sub(height),
        ..area
    };
    let remaining = draw_notices(frame, app, room);
    let area = Rect {
        y: remaining.y,
        height: remaining.height + height,
        ..area
    };
    let x = area.x + area.width.saturating_sub(width) / 2;
    let mut y = area.y + area.height.saturating_sub(height) / 2;

    let logo = Rect::new(x, y, width, START_LOGO_ROWS);
    frame.render_widget(welcome_logo(), logo);
    y += START_LOGO_ROWS + START_LOGO_GAP;

    let prompt = Rect::new(x, y, width, prompt_rows);
    let viewport = draw_start_prompt(frame, app, prompt, prewrapped);
    draw_command_popup(frame, app, prompt);
    let status = Rect::new(x, y + prompt_rows, width, 1);
    draw_status(frame, app, status);
    (prompt, viewport)
}

/// Narrow terminals keep the whole height for the transcript; the dock
/// summarises agents there instead of stacking the panel.
fn body_layout(area: Rect, show_agents: bool, transcript_empty: bool) -> (Rect, Option<Rect>) {
    if !show_agents || transcript_empty || area.width < SIDE_BY_SIDE_WIDTH {
        return (area, None);
    }
    let [transcript, agents] =
        Layout::horizontal([Constraint::Min(40), Constraint::Length(AGENTS_WIDTH)]).areas(area);
    (transcript, Some(agents))
}

/// Reserve a short, full-width strip outside transcript scrolling and hit testing.
/// Limit each message independently so a long notice cannot hide all the others.
fn draw_notices(frame: &mut Frame<'_>, app: &App, mut area: Rect) -> Rect {
    if area.width == 0 {
        return area;
    }
    for text in app.live_notices() {
        if area.height <= 1 {
            break;
        }
        let line = LinkedLine::plain(Line::styled(text.to_owned(), theme::accent()));
        let rows = wrap_linked_tagged_owned([(line, ())], usize::from(area.width));
        for (line, (), _, _) in rows.into_iter().take(usize::from((area.height - 1).min(3))) {
            frame.render_widget(line, Rect { height: 1, ..area });
            area.y += 1;
            area.height -= 1;
        }
    }
    area
}

fn draw_body(frame: &mut Frame<'_>, app: &mut App, images: &mut ImageRuntime, area: Rect) {
    let area = draw_notices(frame, app, area);
    let (transcript, agents) = if app.agents_keyboard_focus {
        let (transcript, agents) = child_body_layout(area);
        (transcript, Some(agents))
    } else {
        body_layout(area, app.show_agents(), app.blocks.is_empty())
    };
    draw_transcript(frame, app, images, transcript);
    if let Some(agents) = agents {
        draw_agents(frame, app, agents);
    } else {
        app.set_agents_viewport(Rect::default(), 0);
    }
}

fn draw_transcript(frame: &mut Frame<'_>, app: &mut App, images: &mut ImageRuntime, area: Rect) {
    let [text_area, bar_area] =
        Layout::horizontal([Constraint::Min(1), Constraint::Length(1)]).areas(area);
    let inner = Rect {
        x: text_area.x + 1,
        width: text_area.width.saturating_sub(2),
        ..text_area
    };
    app.transcript_bar = Rect::default();
    if app.blocks.is_empty() {
        app.row_calls.clear();
        app.row_links.clear();
        app.row_code.clear();
        if app.session_presentation == super::app::SessionPresentation::Welcome {
            frame.render_widget(welcome_logo(), inner);
        }
        return;
    }

    let width = inner.width.max(1) as usize;
    app.viewport = inner.height as usize;
    refresh_transcript_cache_with_images(app, images, width);
    let working_rows: Vec<CachedTranscriptRow> = if app.working() {
        wrap_linked_tagged_owned(
            [(LinkedLine::plain(working_line(app)), (None, None, None))],
            width,
        )
    } else {
        Vec::new()
    };
    let transcript_rows = app.transcript_prefixes.last().copied().unwrap_or(0);
    let total = transcript_rows + usize::from(!working_rows.is_empty()) + working_rows.len();
    let height = inner.height as usize;
    app.total_lines = total;
    app.viewport = height;
    app.transcript_top = inner.y as usize;
    app.transcript_left = inner.x as usize;
    app.transcript_width = inner.width as usize;
    let bottom = total.saturating_sub(height);
    let offset = if app.follow {
        bottom
    } else {
        app.scroll.min(bottom)
    };
    app.scroll = offset;

    app.row_calls.clear();
    app.row_code.clear();
    app.row_links.clear();
    app.row_calls.reserve(height);
    app.row_code.reserve(height);
    app.row_links.reserve(height);
    let mut vis_row = 0usize;
    let end = offset.saturating_add(height);
    let selection_range = app.selection.map(|selection| selection.ordered());
    let mut row_widths = selection_range.map(|_| Vec::with_capacity(height));
    let mut user_rules = Vec::new();
    let mut visible_images: Vec<(usize, usize, Option<String>, i16)> = Vec::new();
    let blocks = &app.blocks;
    let prefixes = &app.transcript_prefixes;
    let cache = &app.transcript_cache;
    let row_calls = &mut app.row_calls;
    let row_code = &mut app.row_code;
    let row_links = &mut app.row_links;
    if offset < transcript_rows && !blocks.is_empty() {
        let mut block_index = prefixes
            .partition_point(|prefix| *prefix <= offset)
            .saturating_sub(1)
            .min(blocks.len() - 1);
        while block_index < blocks.len() {
            let span_start = prefixes[block_index];
            if span_start >= end {
                break;
            }
            if prefixes[block_index + 1] == span_start {
                block_index += 1;
                continue;
            }
            let separator_rows = usize::from(span_start > 0);
            if separator_rows > 0 && offset <= span_start && span_start < end {
                vis_row += 1;
                if let Some(widths) = row_widths.as_mut() {
                    widths.push(0);
                }
                row_calls.push(None);
                row_code.push(None);
                row_links.push(RowLinks::default());
            }
            let content_start = span_start + separator_rows;
            if let Some(block) = &cache[block_index] {
                let first_row = offset.saturating_sub(content_start);
                for (row_index, row) in block.rows.iter().enumerate().skip(first_row) {
                    let absolute = content_start + row_index;
                    if absolute >= end {
                        break;
                    }
                    if let (Some((sel_start, sel_end)), Some(widths)) =
                        (selection_range, row_widths.as_mut())
                    {
                        let line_index = offset + vis_row;
                        widths.push(if line_index >= sel_start.0 && line_index <= sel_end.0 {
                            row.0.width()
                        } else {
                            0
                        });
                    }
                    if inner.width > 0 {
                        draw_line_truncated(
                            frame.buffer_mut(),
                            inner.x,
                            inner.y + vis_row as u16,
                            row.0.style,
                            &row.0.spans,
                            inner.width,
                        );
                    }
                    vis_row += 1;
                    row_calls.push(row.1.0.clone());
                    row_code.push(block.resolved_code_hit(row_index));
                    row_links.push(row.2.clone());
                    if matches!(blocks[block_index], Block::User(_))
                        && row_index + 1 == block.rows.len()
                    {
                        user_rules.push(absolute - offset);
                    }
                }
                for placement in &block.images {
                    let image_start = content_start + placement.row;
                    let image_end = image_start + usize::from(RESERVED_ROWS);
                    if image_start < end && image_end > offset {
                        let y = image_start as isize - offset as isize;
                        visible_images.push((
                            placement.block.unwrap_or(block_index),
                            placement.source,
                            placement.destination.clone(),
                            y.clamp(i16::MIN as isize, i16::MAX as isize) as i16,
                        ));
                    }
                }
            }
            block_index += 1;
        }
    }
    if !working_rows.is_empty() && transcript_rows < end {
        let separator_row = transcript_rows;
        if offset <= separator_row && separator_row < end {
            vis_row += 1;
            if let Some(widths) = row_widths.as_mut() {
                widths.push(0);
            }
            row_calls.push(None);
            row_code.push(None);
            row_links.push(RowLinks::default());
        }
        let content_start = separator_row + 1;
        let first_row = offset.saturating_sub(content_start);
        for (row_index, row) in working_rows.iter().enumerate().skip(first_row) {
            if content_start + row_index >= end {
                break;
            }
            if let (Some((sel_start, sel_end)), Some(widths)) =
                (selection_range, row_widths.as_mut())
            {
                let line_index = offset + vis_row;
                widths.push(if line_index >= sel_start.0 && line_index <= sel_end.0 {
                    row.0.width()
                } else {
                    0
                });
            }
            if inner.width > 0 {
                draw_line_truncated(
                    frame.buffer_mut(),
                    inner.x,
                    inner.y + vis_row as u16,
                    row.0.style,
                    &row.0.spans,
                    inner.width,
                );
            }
            vis_row += 1;
            row_calls.push(row.1.0.clone());
            row_code.push(row.1.1.clone());
            row_links.push(row.2.clone());
        }
    }
    if !user_rules.is_empty() && inner.width > 0 {
        let symbol = ratatui::symbols::border::ROUNDED.horizontal_bottom;
        let buf = frame.buffer_mut();
        let style = theme::accent();
        for row in user_rules {
            let y = inner.y + row as u16;
            if y < buf.area.bottom() {
                for x in inner.x..inner.right().min(buf.area.right()) {
                    buf[(x, y)].set_symbol(symbol).set_style(style);
                }
            }
        }
    }
    if let Some(row_widths) = row_widths.as_deref() {
        draw_selection(frame, app, inner, offset, row_widths);
    }
    for (block_index, source_index, destination, y) in visible_images {
        if let Some(destination) = destination {
            if let Some(image) =
                images.prepare_destination(&destination, &app.root, inner.width.max(1))
            {
                images.render(frame, image, inner, y);
            }
            continue;
        }
        if let Some(Block::AgentParts(parts)) = app.blocks.get(block_index) {
            if let Some(AgentPart::Image(source)) = parts.get(source_index)
                && let Some(image) = images.prepare_assistant(source, inner.width.max(1))
            {
                images.render(frame, image, inner, y);
            }
            continue;
        }
        // User images render as clickable labels, never as inline viewports.
        let Some(Block::Tool(call)) = app.blocks.get(block_index) else {
            continue;
        };
        let sources = &call.images;
        let Some(source) = sources.get(source_index) else {
            continue;
        };
        if let Some(image) = images.prepare_assistant(source, inner.width.max(1)) {
            images.render(frame, image, inner, y);
        }
    }
    if total > height {
        app.transcript_bar = bar_area;
        let mut state = ScrollbarState::new(bottom).position(offset);
        frame.render_stateful_widget(
            Scrollbar::new(ScrollbarOrientation::VerticalRight)
                .begin_symbol(None)
                .end_symbol(None)
                .thumb_style(theme::dim())
                .track_style(theme::faint()),
            bar_area,
            &mut state,
        );
    }
}

/// Restyles the cells a drag selected. The highlight hugs each row's text
/// instead of running to the margin, so it shows exactly what a copy takes.
fn draw_selection(
    frame: &mut Frame<'_>,
    app: &App,
    inner: Rect,
    offset: usize,
    row_widths: &[usize],
) {
    let Some(selection) = app.selection else {
        return;
    };
    let (start, end) = selection.ordered();
    for (row_index, row_width) in row_widths.iter().copied().enumerate() {
        let line = offset + row_index;
        if line < start.0 || line > end.0 {
            continue;
        }
        let from = if line == start.0 { start.1 } else { 0 };
        let to = if line == end.0 {
            (end.1 + 1).min(row_width)
        } else {
            row_width
        };
        let to = to.min(inner.width as usize);
        if from >= to {
            continue;
        }
        frame.buffer_mut().set_style(
            Rect {
                x: inner.x + from as u16,
                y: inner.y + row_index as u16,
                width: (to - from) as u16,
                height: 1,
            },
            theme::selection(),
        );
    }
}

/// Renders `spans` onto a single row, truncating cleanly at `max_width` across
/// span boundaries so a wide grapheme that does not fit stops the whole row.
/// Printable ASCII spans bypass grapheme segmentation and cell-width lookups.
fn draw_line_truncated(
    buf: &mut Buffer,
    x: u16,
    y: u16,
    line_style: Style,
    spans: &[Span<'_>],
    max_width: u16,
) {
    if max_width == 0
        || y < buf.area.top()
        || y >= buf.area.bottom()
        || x < buf.area.left()
        || x >= buf.area.right()
    {
        return;
    }
    let row_width = buf.area.right().saturating_sub(x).min(max_width);
    let mut remaining = row_width;
    let mut col = x;
    for span in spans {
        if remaining == 0 {
            break;
        }
        let style = line_style.patch(span.style);
        let text = span.content.as_ref();
        // Inspect at most `remaining + 1` bytes so huge single-line diagnostics
        // stay O(visible columns); checking the extra byte ensures the last
        // visible ASCII char is not followed by a combining mark.
        let probe_len = text.len().min(usize::from(remaining).saturating_add(1));
        if text.as_bytes()[..probe_len]
            .iter()
            .all(|byte| (0x20..=0x7e).contains(byte))
        {
            let take = text.len().min(usize::from(remaining));
            for offset in 0..take {
                buf[(col, y)]
                    .set_symbol(&text[offset..offset + 1])
                    .set_style(style);
                col += 1;
            }
            remaining -= take as u16;
            if take < text.len() {
                return;
            }
            continue;
        }
        for symbol in UnicodeSegmentation::graphemes(text, true) {
            if symbol.contains(char::is_control) {
                continue;
            }
            let width = symbol.cell_width();
            if width == 0 {
                continue;
            }
            if width > remaining {
                if width > row_width {
                    continue;
                }
                return;
            }
            buf[(col, y)].set_symbol(symbol).set_style(style);
            let mut cont = Style::default();
            if let Some(bg) = style.bg {
                cont = cont.bg(bg);
            }
            if style.add_modifier.contains(Modifier::REVERSED) {
                cont = cont.add_modifier(Modifier::REVERSED);
                if let Some(fg) = style.fg {
                    cont = cont.fg(fg);
                }
            }
            let next_col = col + width;
            col += 1;
            while col < next_col {
                buf[(col, y)].set_symbol(" ").set_style(cont);
                col += 1;
            }
            remaining -= width;
        }
    }
}

fn draw_rainbow_line(buf: &mut Buffer, area: Rect, symbol: &str) {
    let area = area.intersection(buf.area);
    if area.is_empty() {
        return;
    }
    let width = area.width as usize;
    let colors = theme::brand_rainbow();
    let mut x = area.x;
    for (index, color) in colors.iter().enumerate() {
        let start = index * width / colors.len();
        let end = (index + 1) * width / colors.len();
        let len = end - start;
        if len > 0 {
            let style = Style::default().fg(*color);
            for offset in 0..len as u16 {
                buf[(x + offset, area.y)]
                    .set_symbol(symbol)
                    .set_style(style);
            }
            x += len as u16;
        }
    }
}

#[cfg(test)]
fn rainbow_line(width: usize, symbol: &str) -> Line<'static> {
    let colors = theme::brand_rainbow();
    Line::from(
        colors
            .iter()
            .enumerate()
            .filter_map(|(index, color)| {
                let start = index * width / colors.len();
                let end = (index + 1) * width / colors.len();
                (end > start)
                    .then(|| Span::styled(symbol.repeat(end - start), Style::default().fg(*color)))
            })
            .collect::<Vec<_>>(),
    )
}

/// The block-glyph mark as plain text, for the exit message.
pub(super) fn banner_lines() -> [&'static str; 3] {
    ["█   ▀ ▄█▄", "█▄▀ █  █", "█▀▄ █  █▄  by Speakeasy"]
}

fn welcome_logo() -> Paragraph<'static> {
    let lines = vec![
        Line::from(Span::styled("█   ▀ ▄█▄              ", theme::text())),
        Line::from(Span::styled("█▄▀ █  █               ", theme::text())),
        Line::from(vec![
            Span::styled("█▀▄ █  █▄", theme::text()),
            Span::styled("  by Speakeasy", theme::dim()),
        ]),
    ];
    Paragraph::new(lines).alignment(Alignment::Center)
}

fn visible_block_range(app: &App) -> Option<(usize, usize)> {
    let len = app.blocks.len();
    if len == 0 || app.transcript_prefixes.len() != len + 1 {
        return None;
    }
    let total = app.transcript_prefixes.last().copied().unwrap_or(0);
    let viewport = app.viewport.max(1);
    let bottom = total.saturating_sub(viewport);
    let offset = if app.follow {
        bottom
    } else {
        app.scroll.min(bottom)
    };
    let end = offset.saturating_add(viewport);
    let start = app
        .transcript_prefixes
        .partition_point(|prefix| *prefix <= offset)
        .saturating_sub(1)
        .min(len - 1);
    let last = app
        .transcript_prefixes
        .partition_point(|prefix| *prefix < end)
        .saturating_sub(1)
        .min(len - 1);
    Some((start, last.max(start)))
}

fn selection_block_range(app: &App) -> Option<(usize, usize)> {
    let selection = app.selection?;
    let len = app.blocks.len();
    if len == 0 || app.transcript_prefixes.len() != len + 1 {
        return None;
    }
    let (start_cell, end_cell) = selection.ordered();
    let start = app
        .transcript_prefixes
        .partition_point(|prefix| *prefix <= start_cell.0)
        .saturating_sub(1)
        .min(len - 1);
    let end = app
        .transcript_prefixes
        .partition_point(|prefix| *prefix <= end_cell.0)
        .saturating_sub(1)
        .min(len - 1);
    Some((start, end.max(start)))
}

fn mark_evicted_in_range(app: &mut App, start: usize, end: usize) {
    let end = end.min(app.transcript_cache.len().saturating_sub(1));
    for index in start..=end {
        if app.transcript_cache[index]
            .as_ref()
            .is_some_and(|cached| cached.evicted)
        {
            app.transcript_dirty.insert(index);
        }
    }
}

fn evict_distant_transcript_cache(app: &mut App) {
    if app.cached_transcript_rows <= crate::app::MAX_CACHED_TRANSCRIPT_ROWS {
        app.eviction_pinned_floor = None;
        return;
    }
    let len = app.blocks.len();
    let Some((vis_start, vis_end)) = visible_block_range(app) else {
        return;
    };
    let sel_range = selection_block_range(app);
    let floor_key = crate::app::EvictionPinnedFloor {
        cached_rows: app.cached_transcript_rows,
        vis_start,
        vis_end,
        selection: sel_range,
    };
    if app.eviction_pinned_floor == Some(floor_key) {
        return;
    }
    let tail_block = len - 1;
    let target = crate::app::CACHED_TRANSCRIPT_ROWS_TARGET;

    // Collect only evictable resident block indices outside both the visible
    // viewport and any active selection, so an oversized selection never
    // causes repeated scans across pinned history.
    let mut below = Vec::new();
    let mut above = Vec::new();
    match sel_range {
        Some((sel_start, sel_end)) => {
            let below_first_end = vis_start.min(sel_start);
            below.extend(
                app.resident_transcript_blocks
                    .range(..below_first_end)
                    .copied()
                    .filter(|&index| index != tail_block),
            );
            if sel_end.saturating_add(1) < vis_start {
                below.extend(
                    app.resident_transcript_blocks
                        .range(sel_end.saturating_add(1)..vis_start)
                        .copied()
                        .filter(|&index| index != tail_block),
                );
            }
            let above_start = vis_end.saturating_add(1);
            if above_start < sel_start {
                above.extend(
                    app.resident_transcript_blocks
                        .range(above_start..sel_start)
                        .copied()
                        .filter(|&index| index != tail_block),
                );
            }
            let above_second_start = above_start.max(sel_end.saturating_add(1));
            above.extend(
                app.resident_transcript_blocks
                    .range(above_second_start..)
                    .copied()
                    .filter(|&index| index != tail_block),
            );
        }
        None => {
            below.extend(
                app.resident_transcript_blocks
                    .range(..vis_start)
                    .copied()
                    .filter(|&index| index != tail_block),
            );
            above.extend(
                app.resident_transcript_blocks
                    .range(vis_end.saturating_add(1)..)
                    .copied()
                    .filter(|&index| index != tail_block),
            );
        }
    }
    let mut below_idx = 0;

    while app.cached_transcript_rows > target {
        let next = match (below.get(below_idx).copied(), above.last().copied()) {
            (Some(lo), Some(hi)) => {
                if vis_start.saturating_sub(lo) >= hi.saturating_sub(vis_end) {
                    below_idx += 1;
                    lo
                } else {
                    above.pop();
                    hi
                }
            }
            (Some(lo), None) => {
                below_idx += 1;
                lo
            }
            (None, Some(hi)) => {
                above.pop();
                hi
            }
            (None, None) => break,
        };
        app.resident_transcript_blocks.remove(&next);
        if let Some(cached) = app.transcript_cache[next].as_mut()
            && !cached.evicted
        {
            let (freed_rows, freed_rewrap_lines, freed_rewrap_bytes) = cached.evict();
            app.cached_transcript_rows = app.cached_transcript_rows.saturating_sub(freed_rows);
            app.rewrap_cached_lines = app.rewrap_cached_lines.saturating_sub(freed_rewrap_lines);
            app.rewrap_cached_bytes = app.rewrap_cached_bytes.saturating_sub(freed_rewrap_bytes);
        }
    }
    app.eviction_pinned_floor = (app.cached_transcript_rows
        > crate::app::MAX_CACHED_TRANSCRIPT_ROWS)
        .then_some(crate::app::EvictionPinnedFloor {
            cached_rows: app.cached_transcript_rows,
            vis_start,
            vis_end,
            selection: sel_range,
        });
}

/// Renders the transcript, tagging each line with the tool call it belongs to
/// so a click on a card can be traced back to it.
fn refresh_transcript_cache_with_images(app: &mut App, images: &mut ImageRuntime, width: usize) {
    // Resolve content/width changes before choosing the animated viewport.
    // Otherwise a large append or replacement can move follow-bottom to cards
    // outside the old viewport and leave them stale for a frame.
    let refreshed = refresh_transcript_cache_pass(app, images, width, None);
    refresh_transcript_cache_pass(app, images, width, Some(&refreshed));
    // Materialize evicted blocks against the final post-animation prefixes so
    // an animated timer wrap cannot shift an evicted block into view unrendered.
    if let Some((vis_start, vis_end)) = visible_block_range(app) {
        mark_evicted_in_range(app, vis_start, vis_end);
    }
    if let Some((sel_start, sel_end)) = selection_block_range(app) {
        mark_evicted_in_range(app, sel_start, sel_end);
    }
    if !app.transcript_dirty.is_empty() {
        refresh_transcript_cache_pass(app, images, width, None);
    }
    evict_distant_transcript_cache(app);
}

fn refresh_transcript_cache_pass(
    app: &mut App,
    images: &mut ImageRuntime,
    width: usize,
    refreshed_content: Option<&[usize]>,
) -> Vec<usize> {
    let structure_changed = app.transcript_revisions.len() != app.blocks.len()
        || app.transcript_cache.len() != app.blocks.len()
        || app.transcript_prefixes.len() != app.blocks.len() + 1;
    if structure_changed {
        app.sync_transcript_cache();
    }
    let width_changed = app.transcript_cache_width != width;
    let mut layout_changed = structure_changed || width_changed;
    if width_changed {
        app.transcript_cache_width = width;
        app.transcript_dirty.extend(0..app.blocks.len());
    }
    // Content changes are always refreshed, but animation alone must not
    // rebuild every running card in a long, scrolled-away transcript. Include
    // a viewport of slack for working rows and small timer-wrap changes.
    let total = app.transcript_prefixes.last().copied().unwrap_or(0);
    let viewport = app.viewport.max(1);
    let top = if app.follow {
        total.saturating_sub(viewport)
    } else {
        app.scroll
    };
    let animated_owners: std::collections::BTreeSet<_> = if let Some(refreshed) = refreshed_content
    {
        app.transcript_dynamic
            .iter()
            .map(|index| app.tool_owners.get(index).copied().unwrap_or(*index))
            .filter(|&index| {
                refreshed.binary_search(&index).is_err()
                    && app.transcript_prefixes[index + 1] > top.saturating_sub(viewport)
                    && app.transcript_prefixes[index] < top.saturating_add(viewport * 2)
            })
            .collect()
    } else {
        std::collections::BTreeSet::new()
    };
    app.transcript_dirty.extend(animated_owners.iter().copied());
    let dirty = std::mem::take(&mut app.transcript_dirty);
    let mut first_changed_count = app.blocks.len();
    let mut last_changed_count = 0;
    // Dirty indices are ordered, so this remains sorted for cheap membership
    // checks in the animation pass without allocating another tree.
    let mut refreshed = Vec::new();
    for block_index in dirty {
        let dynamic = match &app.blocks[block_index] {
            Block::Thought { closed, .. } => !closed,
            Block::Tool(call) => call.running() && !call.timing_closed,
            _ => false,
        };
        let revision = app.transcript_revisions[block_index];
        if !width_changed
            && !dynamic
            && !animated_owners.contains(&block_index)
            && app.transcript_cache[block_index]
                .as_ref()
                .is_some_and(|cached| cached.revision == revision && !cached.evicted)
        {
            continue;
        }
        if width_changed
            && width > 0
            && !dynamic
            && !animated_owners.contains(&block_index)
            && let Some(cached) = app.transcript_cache[block_index].as_mut()
            && cached.revision == revision
            && cached.images_enabled == images.enabled()
            && !cached.has_table
            && cached.rendered_width > 0
            && cached.max_line_width <= cached.rendered_width
            && cached.max_line_width <= width
        {
            cached.rendered_width = width;
            continue;
        }
        let missing = app.transcript_cache[block_index].is_none();
        let was_evicted = app.transcript_cache[block_index]
            .as_ref()
            .is_some_and(|cached| cached.evicted);
        let old_count = app.transcript_cache[block_index]
            .as_ref()
            .map_or(0, |cached| cached.row_count);
        let old_materialized_rows = app.transcript_cache[block_index]
            .as_ref()
            .map_or(0, |cached| cached.rows.len());
        let text = match &app.blocks[block_index] {
            Block::Agent(text) => Some(text.as_str()),
            Block::AgentParts(parts) => match parts.as_slice() {
                [AgentPart::Text(text)] => Some(text.as_str()),
                _ => None,
            },
            _ => None,
        };
        let mut cached = if let Some(text) = text {
            let taken = app.transcript_cache[block_index].take();
            let can_rewrap = width_changed
                && width > 0
                && taken.as_ref().is_some_and(|existing| {
                    existing.revision == revision
                        && existing.images_enabled == images.enabled()
                        && !existing.has_table
                        && !existing.has_open_fence
                        && existing.rewrap_lines.is_some()
                });
            if can_rewrap && let Some(mut existing) = taken {
                if let (Some(start_line), Some(content_end)) =
                    (existing.open_fence_start_line, existing.open_fence_end)
                    && let Some(lines) = existing.rewrap_lines.as_mut()
                {
                    let end = existing.prefix_lines.min(lines.len());
                    for line in &mut lines[start_line.min(end)..end] {
                        if let Some(hit) = &mut line.1.1 {
                            hit.range.end = content_end;
                        }
                    }
                }
                existing.open_fence_start_row = None;
                existing.open_fence_start_line = None;
                existing.open_fence_end = None;
                if let Some(lines) = existing.rewrap_lines.as_ref() {
                    existing.rows = wrap_linked_tagged(lines, width);
                }
                existing.row_count = existing.rows.len();
                existing.evicted = false;
                existing.rendered_width = width;
                existing.prefix_valid = false;
                existing
            } else {
                if let Some(cached) = taken.as_ref()
                    && let Some(lines) = cached.rewrap_lines.as_ref()
                {
                    app.rewrap_cached_lines = app.rewrap_cached_lines.saturating_sub(lines.len());
                    app.rewrap_cached_bytes =
                        app.rewrap_cached_bytes.saturating_sub(cached.rewrap_bytes);
                }
                let previous = taken.filter(|_| !width_changed);
                let remaining_rewrap_lines =
                    MAX_REWRAP_CACHED_LINES.saturating_sub(app.rewrap_cached_lines);
                let remaining_rewrap_bytes =
                    MAX_REWRAP_CACHED_BYTES.saturating_sub(app.rewrap_cached_bytes);
                let built = incremental_agent_rows(
                    text,
                    block_index,
                    width,
                    images.enabled(),
                    revision,
                    previous,
                    remaining_rewrap_lines,
                    remaining_rewrap_bytes,
                );
                if let Some(lines) = built.rewrap_lines.as_ref() {
                    app.rewrap_cached_lines += lines.len();
                    app.rewrap_cached_bytes += built.rewrap_bytes;
                }
                built
            }
        } else {
            if let Some(cached) = app.transcript_cache[block_index].as_ref()
                && let Some(lines) = cached.rewrap_lines.as_ref()
            {
                app.rewrap_cached_lines = app.rewrap_cached_lines.saturating_sub(lines.len());
                app.rewrap_cached_bytes =
                    app.rewrap_cached_bytes.saturating_sub(cached.rewrap_bytes);
            }
            let (rows, cached_images, max_line_width) =
                if let Block::User(message) = &app.blocks[block_index] {
                    let (rows, max_width) = user_block_rows_with_width(message, width);
                    (rows, Vec::new(), max_width)
                } else {
                    let (rows, cached_images) =
                        transcript_block_rows(app, block_index, width, images.enabled());
                    (rows, cached_images, usize::MAX)
                };
            let row_count = rows.len();
            CachedTranscriptBlock {
                revision,
                rows,
                row_count,
                evicted: false,
                images: cached_images,
                stable_prefix_len: 0,
                prefix_valid: true,
                prefix_rows: 0,
                prefix_lines: 0,
                prefix_syntax_budget: markdown::SYNTAX_DOCUMENT_BUDGET,
                prefix_open_fence: None,
                open_fence_start_row: None,
                open_fence_start_line: None,
                open_fence_end: None,
                rendered_width: width,
                images_enabled: images.enabled(),
                max_line_width,
                prefix_max_line_width: max_line_width,
                has_table: false,
                has_open_fence: false,
                rewrap_lines: None,
                rewrap_bytes: 0,
            }
        };
        if missing || cached.row_count != old_count {
            first_changed_count = first_changed_count.min(block_index);
            last_changed_count = block_index;
            layout_changed |= !missing;
        }
        let next_cached_rows = app
            .cached_transcript_rows
            .saturating_sub(old_materialized_rows)
            + cached.rows.len();
        // On terminal resize, measure updated height metadata for already-evicted
        // or over-budget blocks without retaining their rendered rows in memory;
        // visible blocks are materialized after final prefixes are computed.
        if width_changed
            && (was_evicted || next_cached_rows > crate::app::MAX_CACHED_TRANSCRIPT_ROWS)
        {
            let (_, freed_rewrap_lines, freed_rewrap_bytes) = cached.evict();
            app.rewrap_cached_lines = app.rewrap_cached_lines.saturating_sub(freed_rewrap_lines);
            app.rewrap_cached_bytes = app.rewrap_cached_bytes.saturating_sub(freed_rewrap_bytes);
        }
        app.cached_transcript_rows = app
            .cached_transcript_rows
            .saturating_sub(old_materialized_rows)
            + cached.rows.len();
        if cached.evicted {
            app.resident_transcript_blocks.remove(&block_index);
        } else {
            app.resident_transcript_blocks.insert(block_index);
        }
        app.transcript_cache[block_index] = Some(cached);
        if refreshed_content.is_none() {
            refreshed.push(block_index);
        }
        if dynamic {
            app.transcript_dynamic.insert(block_index);
        } else {
            app.transcript_dynamic.remove(&block_index);
        }
    }
    for index in first_changed_count..app.blocks.len() {
        let rows = app.transcript_cache[index]
            .as_ref()
            .map_or(0, |cached| cached.row_count);
        let next = app.transcript_prefixes[index]
            + rows
            + usize::from(rows > 0 && app.transcript_prefixes[index] > 0);
        let unchanged = next == app.transcript_prefixes[index + 1];
        app.transcript_prefixes[index + 1] = next;
        if index >= last_changed_count && unchanged {
            break;
        }
    }
    if layout_changed {
        app.clear_transcript_interaction();
    }
    refreshed
}

/// Cache only complete, line-local source lines. The first potentially structural
/// line and everything after it remain one renderer input: table lookahead,
/// unfinished fences (including copy ranges), links and images retain the full
/// renderer's semantics. Replacements and width changes safely start over.
fn rewrap_lines_bytes(lines: &[TaggedTranscriptLine]) -> usize {
    lines
        .iter()
        .fold(std::mem::size_of_val(lines), |acc, (line, (tool, _, _))| {
            acc + line.heap_bytes() + tool.as_deref().map_or(0, str::len)
        })
}

#[allow(clippy::too_many_arguments)]
fn incremental_agent_rows(
    text: &str,
    block: usize,
    width: usize,
    reserve_images: bool,
    revision: u64,
    previous: Option<CachedTranscriptBlock>,
    remaining_rewrap_lines: usize,
    remaining_rewrap_bytes: usize,
) -> CachedTranscriptBlock {
    let mut cached = previous
        .filter(|cached| {
            !cached.evicted
                && cached.prefix_valid
                && cached.stable_prefix_len <= text.len()
                && text.is_char_boundary(cached.stable_prefix_len)
        })
        .unwrap_or_else(|| CachedTranscriptBlock {
            revision,
            rows: Vec::new(),
            row_count: 0,
            evicted: false,
            images: Vec::new(),
            stable_prefix_len: 0,
            prefix_valid: true,
            prefix_rows: 0,
            prefix_lines: 0,
            prefix_syntax_budget: markdown::SYNTAX_DOCUMENT_BUDGET,
            prefix_open_fence: None,
            open_fence_start_row: None,
            open_fence_start_line: None,
            open_fence_end: None,
            rendered_width: width,
            images_enabled: reserve_images,
            max_line_width: 0,
            prefix_max_line_width: 0,
            has_table: false,
            has_open_fence: false,
            rewrap_lines: None,
            rewrap_bytes: 0,
        });
    let offset = cached.stable_prefix_len;
    let suffix = &text[offset..];
    let (stable_bytes, stable_lines) =
        markdown::stable_prefix_split(suffix, reserve_images, cached.prefix_open_fence.as_ref());
    cached.rows.truncate(cached.prefix_rows);
    let mut retained_rewrap = if offset == 0 {
        Some(Vec::new())
    } else if let Some(mut lines) = cached.rewrap_lines.take() {
        lines.truncate(cached.prefix_lines);
        Some(lines)
    } else {
        None
    };
    let initial_fence = cached.prefix_open_fence.take();
    let keep_suffix_lines = retained_rewrap.is_some();
    let rendered = agent_block_rows_incremental(
        text,
        offset,
        block,
        width,
        reserve_images,
        cached.prefix_syntax_budget,
        initial_fence,
        stable_lines,
        keep_suffix_lines,
    );
    let mut rows = rendered.rows;
    let mut images = rendered.images;
    let new_prefix_rows = rows
        .iter()
        .take_while(|row| row.1.2.is_some_and(|line| line < stable_lines))
        .count();
    let next_open_fence_start_row = if rendered.fence_after_prefix.is_some() {
        if let Some(opened_line) = rendered.opened_fence_line {
            let offset_row = rows
                .iter()
                .position(|row| row.1.2 == Some(opened_line))
                .unwrap_or(0);
            Some(cached.prefix_rows + offset_row)
        } else {
            cached.open_fence_start_row
        }
    } else {
        None
    };
    let next_open_fence_start_line = if rendered.fence_after_prefix.is_some() {
        if let Some(opened_line) = rendered.opened_fence_line {
            Some(cached.prefix_lines + opened_line)
        } else {
            cached.open_fence_start_line
        }
    } else {
        None
    };
    let fence_closed =
        rendered.fence_after_prefix.is_none() || rendered.opened_fence_line.is_some();
    if fence_closed
        && let (Some(start_row), Some(content_end)) =
            (cached.open_fence_start_row, rendered.continued_fence_end)
    {
        for row in &mut cached.rows[start_row..cached.prefix_rows] {
            if let Some(hit) = &mut row.1.1 {
                hit.range.end = content_end;
            }
        }
    }
    if fence_closed
        && let (Some(start_line), Some(content_end)) =
            (cached.open_fence_start_line, rendered.continued_fence_end)
        && let Some(rewrap) = retained_rewrap.as_mut()
    {
        let end = cached.prefix_lines.min(rewrap.len());
        for line in &mut rewrap[start_line.min(end)..end] {
            if let Some(hit) = &mut line.1.1 {
                hit.range.end = content_end;
            }
        }
    }
    let next_open_fence_end = if rendered.fence_after_prefix.is_some() {
        if rendered.opened_fence_line.is_some() {
            None
        } else {
            rendered.continued_fence_end
        }
    } else {
        None
    };
    for row in &mut rows {
        if let Some(line) = &mut row.1.2 {
            *line += cached.prefix_lines;
        }
    }
    for image in &mut images {
        image.row += cached.rows.len();
    }
    let block_syntax_highlighted = cached.prefix_syntax_budget < markdown::SYNTAX_DOCUMENT_BUDGET
        || rendered.syntax_highlighted;
    let (rewrap_lines, rewrap_bytes) = if block_syntax_highlighted
        && !rendered.has_table
        && images.is_empty()
        && let Some(mut prefix_rewrap) = retained_rewrap
        && let Some(mut suffix_rewrap) = rendered.rewrap_lines
    {
        for line in &mut suffix_rewrap {
            if let Some(index) = &mut line.1.2 {
                *index += cached.prefix_lines;
            }
        }
        prefix_rewrap.extend(suffix_rewrap);
        let bytes = rewrap_lines_bytes(&prefix_rewrap);
        if prefix_rewrap.len() <= remaining_rewrap_lines && bytes <= remaining_rewrap_bytes {
            (Some(prefix_rewrap), bytes)
        } else {
            (None, 0)
        }
    } else {
        (None, 0)
    };
    cached.rows.extend(rows);
    cached.row_count = cached.rows.len();
    cached.evicted = false;
    cached.images = images;
    cached.stable_prefix_len += stable_bytes;
    cached.prefix_rows += new_prefix_rows;
    cached.prefix_lines += stable_lines;
    cached.prefix_syntax_budget = rendered.budget_after_prefix;
    cached.prefix_open_fence = rendered.fence_after_prefix;
    cached.open_fence_start_row = next_open_fence_start_row;
    cached.open_fence_start_line = next_open_fence_start_line;
    cached.open_fence_end = next_open_fence_end;
    cached.rendered_width = width;
    cached.images_enabled = reserve_images;
    cached.prefix_max_line_width = cached
        .prefix_max_line_width
        .max(rendered.prefix_max_line_width);
    cached.max_line_width = cached.prefix_max_line_width.max(rendered.max_line_width);
    cached.has_table = rendered.has_table;
    cached.has_open_fence = rendered.has_open_fence;
    cached.rewrap_lines = rewrap_lines;
    cached.rewrap_bytes = rewrap_bytes;
    cached.revision = revision;
    cached
}

fn user_block_rows(message: &UserMessage, width: usize) -> Vec<CachedTranscriptRow> {
    user_block_rows_with_width(message, width).0
}

fn user_block_rows_with_width(
    message: &UserMessage,
    width: usize,
) -> (Vec<CachedTranscriptRow>, usize) {
    let mut rows = Vec::new();
    let mut max_line_width = 0;
    let mut line_start = 0;
    for (line_index, text) in message.text.split('\n').enumerate() {
        let mut line = user_line("", line_index == 0);
        let mut labels = message
            .images
            .iter()
            .filter_map(|image| {
                let range = image.open_label.as_ref()?;
                (range.start >= line_start && range.end <= line_start + text.len()).then(|| {
                    (
                        range.start - line_start..range.end - line_start,
                        image.open_target(),
                    )
                })
            })
            .collect::<Vec<_>>();
        labels.sort_by_key(|(range, _)| range.start);
        line.extend_linked(markdown::inline_spans_with_image_labels(
            text,
            theme::bold(theme::text_color()),
            &labels,
        ));
        line_start += text.len() + 1;
        let (wrapped, line_width, _) =
            wrap_linked_tagged_owned_measured([(line, (None, None, Some(line_index)))], width, 0);
        max_line_width = max_line_width.max(line_width);
        rows.extend(wrapped);
    }
    // Reserve a visual-only rule row. Join its empty source to the preceding
    // logical line so copying across blocks adds neither glyphs nor line breaks.
    // draw_transcript paints the rule over this row.
    let source_line = rows.last().and_then(|row| row.1.2);
    rows.push((
        Line::default(),
        (None, None, source_line),
        RowLinks::default(),
        String::new(),
    ));
    (rows, max_line_width)
}

/// Place viewports at complete image boundaries before wrapping following prose.
/// Preserve inline style context and keep tables intact as layout units.
struct IncrementalAgentRows {
    rows: Vec<CachedTranscriptRow>,
    images: Vec<CachedTranscriptImage>,
    budget_after_prefix: usize,
    fence_after_prefix: Option<markdown::OpenFenceState>,
    continued_fence_end: Option<usize>,
    opened_fence_line: Option<usize>,
    max_line_width: usize,
    prefix_max_line_width: usize,
    has_table: bool,
    syntax_highlighted: bool,
    has_open_fence: bool,
    rewrap_lines: Option<Vec<TaggedTranscriptLine>>,
}

fn agent_block_rows(
    text: &str,
    block_index: usize,
    width: usize,
    reserve_images: bool,
) -> (Vec<CachedTranscriptRow>, Vec<CachedTranscriptImage>) {
    let rendered = agent_block_rows_incremental(
        text,
        0,
        block_index,
        width,
        reserve_images,
        markdown::SYNTAX_DOCUMENT_BUDGET,
        None,
        0,
        false,
    );
    (rendered.rows, rendered.images)
}

#[allow(clippy::too_many_arguments)]
fn agent_block_rows_incremental(
    full_text: &str,
    base_offset: usize,
    block_index: usize,
    width: usize,
    reserve_images: bool,
    syntax_budget: usize,
    initial_fence: Option<markdown::OpenFenceState>,
    prefix_lines: usize,
    retain_rewrap_lines: bool,
) -> IncrementalAgentRows {
    let text = &full_text[base_offset..];
    let mut rows = Vec::new();
    let mut placements = Vec::new();
    let initial_fence_marker = initial_fence.as_ref().map(|f| (f.marker, f.length));
    let image_references = if reserve_images && text.contains("![") {
        markdown::image_references_with_fence(text, initial_fence_marker)
    } else {
        Vec::new()
    };
    let has_images = !image_references.is_empty();
    let rendered = markdown::render_copyable_incremental(
        full_text,
        base_offset,
        Some(width),
        has_images,
        syntax_budget,
        initial_fence,
        prefix_lines,
    );
    if !has_images {
        let keep_rewrap = retain_rewrap_lines
            && !rendered.has_table
            && (syntax_budget < markdown::SYNTAX_DOCUMENT_BUDGET || rendered.syntax_highlighted);
        let mapped = rendered
            .lines
            .into_iter()
            .enumerate()
            .map(|(line_index, (line, code, _))| {
                let code = code.map(|range| CodeHit {
                    block: block_index,
                    range,
                });
                (line, (None, code, Some(line_index)))
            });
        let (wrapped, max_line_width, prefix_max_line_width, rewrap_lines) = if keep_rewrap {
            let lines = mapped.collect::<Vec<TaggedTranscriptLine>>();
            let (wrapped, max_w, prefix_w) =
                wrap_linked_tagged_measured(&lines, width, prefix_lines);
            (wrapped, max_w, prefix_w, Some(lines))
        } else {
            let (wrapped, max_w, prefix_w) =
                wrap_linked_tagged_owned_measured(mapped, width, prefix_lines);
            (wrapped, max_w, prefix_w, None)
        };
        rows.extend(wrapped);
        return IncrementalAgentRows {
            rows,
            images: placements,
            budget_after_prefix: rendered.budget_after_prefix,
            fence_after_prefix: rendered.fence_after_prefix,
            continued_fence_end: rendered.continued_fence_end,
            opened_fence_line: rendered.opened_fence_line,
            max_line_width,
            prefix_max_line_width,
            has_table: rendered.has_table,
            syntax_highlighted: rendered.syntax_highlighted,
            has_open_fence: rendered.has_open_fence,
            rewrap_lines,
        };
    }
    let mut references = image_references.into_iter().peekable();
    let mut max_line_width = 0;
    let mut prefix_max_line_width = 0;
    for (line_index, (line, code, source)) in rendered.lines.into_iter().enumerate() {
        let code = code.map(|range| CodeHit {
            block: block_index,
            range,
        });
        let (wrapped, line_width, _) =
            wrap_linked_tagged_owned_measured([(line, (None, code, Some(line_index)))], width, 0);
        max_line_width = max_line_width.max(line_width);
        if line_index < prefix_lines {
            prefix_max_line_width = prefix_max_line_width.max(line_width);
        }
        rows.extend(wrapped);
        while references
            .peek()
            .is_some_and(|(range, _)| range.end <= source.end)
        {
            let Some((_, destination)) = references.next() else {
                break;
            };
            let row = rows.len();
            rows.extend((0..RESERVED_ROWS).map(|_| {
                (
                    Line::default(),
                    (None, None, None),
                    RowLinks::default(),
                    String::new(),
                )
            }));
            placements.push(CachedTranscriptImage {
                block: None,
                source: 0,
                row,
                destination: Some(destination),
            });
        }
    }
    IncrementalAgentRows {
        rows,
        images: placements,
        budget_after_prefix: rendered.budget_after_prefix,
        fence_after_prefix: rendered.fence_after_prefix,
        continued_fence_end: rendered.continued_fence_end,
        opened_fence_line: rendered.opened_fence_line,
        max_line_width,
        prefix_max_line_width,
        has_table: rendered.has_table,
        syntax_highlighted: rendered.syntax_highlighted,
        has_open_fence: rendered.has_open_fence,
        rewrap_lines: None,
    }
}

fn spans_width(spans: &[Span<'_>]) -> usize {
    spans.iter().map(Span::width).sum()
}

fn append_agent_rows(
    rows: &mut Vec<CachedTranscriptRow>,
    text: &str,
    offset: usize,
    block: usize,
    width: usize,
) {
    let rendered = markdown::render_copyable_incremental(
        text,
        0,
        Some(width),
        false,
        markdown::SYNTAX_DOCUMENT_BUDGET,
        None,
        0,
    );
    rows.extend(wrap_linked_tagged_owned(
        rendered
            .lines
            .into_iter()
            .enumerate()
            .map(|(line_index, (line, code, _))| {
                let code = code.map(|range| CodeHit {
                    block,
                    range: range.start + offset..range.end + offset,
                });
                (line, (None, code, Some(line_index)))
            }),
        width,
    ));
}

fn agent_parts_rows(
    parts: &[AgentPart],
    block_index: usize,
    width: usize,
    reserve_images: bool,
) -> (Vec<CachedTranscriptRow>, Vec<CachedTranscriptImage>) {
    let mut rows = Vec::new();
    let mut placements = Vec::new();
    let mut text_offset = 0;
    for (source, part) in parts.iter().enumerate() {
        match part {
            AgentPart::Text(text) => {
                let (mut part_rows, part_images) =
                    agent_block_rows(text, block_index, width, reserve_images);
                for row in &mut part_rows {
                    if let Some(hit) = &mut row.1.1 {
                        hit.range.start += text_offset;
                        hit.range.end += text_offset;
                    }
                }
                placements.extend(part_images.into_iter().map(|mut image| {
                    image.row += rows.len();
                    image
                }));
                rows.extend(part_rows);
                text_offset += text.len();
            }
            AgentPart::Image(image) => {
                append_agent_rows(
                    &mut rows,
                    &format!("[Image: {}]", image.mime_type),
                    text_offset,
                    block_index,
                    width,
                );
                if reserve_images {
                    let row = rows.len();
                    rows.extend((0..RESERVED_ROWS).map(|_| {
                        (
                            Line::default(),
                            (None, None, None),
                            RowLinks::default(),
                            String::new(),
                        )
                    }));
                    placements.push(CachedTranscriptImage {
                        block: None,
                        source,
                        row,
                        destination: None,
                    });
                }
            }
        }
    }
    (rows, placements)
}

/// Canonical children keep their own selection tags and image sources. Only a
/// bounded page is materialized, before wrapping rows or reserving image cells.
fn transcript_block_rows(
    app: &App,
    block_index: usize,
    width: usize,
    reserve_images: bool,
) -> (Vec<CachedTranscriptRow>, Vec<CachedTranscriptImage>) {
    if app.tool_owners.contains_key(&block_index) {
        return (Vec::new(), Vec::new());
    }
    let (mut rows, mut images) =
        single_transcript_block_rows(app, block_index, width, reserve_images);
    let Block::Tool(call) = &app.blocks[block_index] else {
        return (rows, images);
    };
    let (children, start, total) = app.child_window(block_index);
    if total == 0 {
        return (rows, images);
    }
    // Lanes stay visible while the program runs; a finished program folds
    // them behind its call count until opened.
    let collapsed_by_user = call.expansion_explicit && !call.expanded;
    let show = (call.running() && !collapsed_by_user)
        || (call.expanded && call.compose_view == ComposeView::Output);
    if show {
        if total > children.len() {
            let label = format!(
                "   ┃ calls {}–{} of {total} · alt+PgUp/PgDn",
                start + 1,
                start + children.len()
            );
            let call_id = rows
                .first()
                .and_then(|row| row.1.0.clone())
                .unwrap_or_else(|| Arc::<str>::from(call.id.as_str()));
            rows.extend(wrap_linked_tagged(
                &[(
                    LinkedLine::plain(Line::from(Span::styled(label, theme::faint()))),
                    (Some(call_id), None, None),
                )],
                width,
            ));
        }
        for &child in children {
            let (mut child_rows, child_images) = single_transcript_block_rows(
                app,
                child,
                width.saturating_sub(3).max(1),
                reserve_images,
            );
            images.extend(child_images.into_iter().map(|mut image| {
                image.block = Some(child);
                image.row += rows.len();
                image
            }));
            for row in &mut child_rows {
                row.0.spans.insert(0, Span::styled("   ", theme::faint()));
            }
            rows.extend(child_rows);
        }
    }
    (rows, images)
}

fn single_transcript_block_rows(
    app: &App,
    block_index: usize,
    width: usize,
    reserve_images: bool,
) -> (Vec<CachedTranscriptRow>, Vec<CachedTranscriptImage>) {
    let block = &app.blocks[block_index];
    let (block_lines, call) = match block {
        Block::User(message) => return (user_block_rows(message, width), Vec::new()),
        Block::Agent(text) => return agent_block_rows(text, block_index, width, reserve_images),
        Block::AgentParts(parts) => {
            return agent_parts_rows(parts, block_index, width, reserve_images);
        }
        Block::Thought {
            text,
            started,
            millis,
            closed,
        } => (
            uncopyable(plain_lines(thought_lines(
                app,
                text,
                super::app::observed_duration(*started, Some(std::time::Instant::now())),
                *millis,
                *closed,
            ))),
            None,
        ),
        Block::Tool(call) => (
            uncopyable(plain_lines(tool_lines(
                app,
                call,
                app.transcript_call_is_focused(block_index),
                width,
                block_index,
            ))),
            Some(Arc::<str>::from(call.id.as_str())),
        ),
        Block::TurnDuration {
            background,
            since_prompt,
            ..
        } => (
            uncopyable(plain_lines(vec![turn_end_line(*background, *since_prompt)])),
            None,
        ),
        Block::BackgroundResult {
            title,
            millis,
            failed,
        } => (
            uncopyable(plain_lines(vec![spread(
                vec![
                    Span::styled("↩ ", theme::faint()),
                    Span::styled(
                        truncate_to_width(title, width.saturating_sub(40).max(8)),
                        theme::bold(theme::text_color()),
                    ),
                ],
                vec![
                    Span::styled(
                        format!("background result · {}", timing_label(*millis)),
                        theme::dim(),
                    ),
                    Span::styled(
                        if *failed { " failed" } else { "" },
                        Style::default().fg(theme::error_color()),
                    ),
                ],
                width,
            )])),
            None,
        ),
        Block::Compacted { reason, millis } => (
            uncopyable(plain_lines(vec![Line::from(vec![
                Span::styled("⇅ ", theme::faint()),
                Span::styled("compacted context", theme::bold(theme::text_color())),
                Span::styled(
                    format!(
                        "  {} · {}",
                        theme::duration(*millis),
                        if reason.contains("Threshold") {
                            "reached 80% of the window".to_owned()
                        } else {
                            reason.to_lowercase()
                        }
                    ),
                    theme::dim(),
                ),
            ])])),
            None,
        ),
        Block::Notice(text) => (
            uncopyable(plain_lines(vec![Line::from(Span::styled(
                format!("· {text}"),
                theme::faint(),
            ))])),
            None,
        ),
        Block::Error(text) => (
            uncopyable(plain_lines(vec![Line::from(vec![
                Span::styled("✗ ", theme::bold(theme::error_color())),
                Span::styled(text.clone(), theme::text()),
            ])])),
            None,
        ),
    };
    let mut rows = wrap_linked_tagged_owned(
        block_lines
            .into_iter()
            .enumerate()
            .map(|(line_index, (line, code))| {
                let code = code.map(|range| CodeHit {
                    block: block_index,
                    range,
                });
                (line, (call.clone(), code, Some(line_index)))
            }),
        width,
    );
    let mut placements = Vec::new();
    if let Block::Tool(tool_call) = block
        && tool_call.expanded
        && (!tool_call.is_compose() || tool_call.compose_view == ComposeView::Output)
    {
        let call_id = call.unwrap_or_else(|| Arc::<str>::from(tool_call.id.as_str()));
        for (source, image) in tool_call.images.iter().enumerate() {
            rows.extend(wrap_linked_tagged_owned(
                [(
                    LinkedLine::plain(Line::from(Span::styled(
                        format!("   [Image: {}]", image.mime_type),
                        theme::dim(),
                    ))),
                    (Some(Arc::clone(&call_id)), None, None),
                )],
                width,
            ));
            if !reserve_images {
                continue;
            }
            let row = rows.len();
            rows.extend((0..RESERVED_ROWS).map(|_| {
                (
                    Line::default(),
                    (Some(Arc::clone(&call_id)), None, None),
                    RowLinks::default(),
                    String::new(),
                )
            }));
            placements.push(CachedTranscriptImage {
                block: None,
                source,
                row,
                destination: None,
            });
        }
    }
    (rows, placements)
}

fn uncopyable(lines: Vec<LinkedLine>) -> Vec<(LinkedLine, Option<Range<usize>>)> {
    lines.into_iter().map(|line| (line, None)).collect()
}

fn plain_lines(lines: Vec<Line<'static>>) -> Vec<LinkedLine> {
    lines.into_iter().map(LinkedLine::plain).collect()
}

fn user_line(text: &str, first: bool) -> LinkedLine {
    let mut spans = vec![LinkedSpan {
        span: Span::styled(
            if first { "› " } else { "  " },
            theme::bold(theme::accent_color()),
        ),
        url: None,
        image_end: false,
    }];
    spans.extend(markdown::inline_spans(
        text,
        theme::bold(theme::text_color()),
    ));
    LinkedLine::new(spans).with_leading_gutter()
}

/// Left-aligned content with meta pushed to the right edge; falls back to a
/// plain run when the row is too narrow to spread.
fn spread(mut left: Vec<Span<'static>>, right: Vec<Span<'static>>, width: usize) -> Line<'static> {
    if right.is_empty() {
        return Line::from(left);
    }
    let used = spans_width(&left) + spans_width(&right);
    let gap = if used + 2 <= width { width - used } else { 2 };
    left.push(Span::raw(spaces(gap)));
    left.extend(right);
    Line::from(left)
}

/// A turn's end: wall time since the user's prompt, and whether work is
/// still running in the background. Turns restart on their own after a
/// detached result lands, so per-turn figures would say little; the clock
/// keeps running until nothing is left in the background.
fn timing_label(millis: Option<u64>) -> String {
    millis
        .map(theme::duration)
        .unwrap_or_else(|| "timing unknown".into())
}

fn turn_end_line(background: usize, since_prompt: Option<u64>) -> Line<'static> {
    let mut spans = vec![Span::styled("· ", theme::faint())];
    if background > 0 {
        spans.push(Span::styled("◔ ", Style::default().fg(theme::warn_color())));
        spans.push(Span::styled(
            format!(
                "{background} in background · {} so far",
                timing_label(since_prompt)
            ),
            theme::faint(),
        ));
    } else {
        spans.push(Span::styled(timing_label(since_prompt), theme::faint()));
    }
    Line::from(spans)
}

/// The most recent reasoning heading, as the fold's label.
fn thought_heading(text: &str) -> Option<String> {
    text.lines()
        .rev()
        .map(|line| line.trim().trim_matches('*').trim())
        .find(|line| !line.is_empty())
        .map(|line| truncate_to_width(line, 72))
}

fn thought_lines(
    app: &App,
    text: &str,
    running_millis: Option<u64>,
    millis: Option<u64>,
    closed: bool,
) -> Vec<Line<'static>> {
    let elapsed = if closed { millis } else { running_millis };
    if !app.show_thoughts {
        return vec![if closed {
            Line::from(vec![
                Span::styled("⋮ ", theme::faint()),
                Span::styled(
                    format!("thought {} · ^t", timing_label(elapsed)),
                    theme::faint(),
                ),
            ])
        } else {
            Line::from(vec![
                Span::styled("⋮ ", Style::default().fg(theme::running_color())),
                Span::styled("thinking", theme::dim()),
                Span::styled(
                    thought_heading(text).map_or(String::new(), |heading| format!(" · {heading}")),
                    theme::text(),
                ),
                Span::styled(format!(" · {}", timing_label(elapsed)), theme::dim()),
            ])
        }];
    }
    let style = theme::dim().add_modifier(Modifier::ITALIC);
    let all: Vec<&str> = text.split('\n').collect();
    let shown = all.as_slice();
    shown
        .iter()
        .map(|line| {
            Line::from(vec![
                Span::styled("⋮ ", theme::faint()),
                Span::styled((*line).to_string(), style),
            ])
        })
        .collect()
}

fn tool_lines(
    app: &App,
    call: &ToolCall,
    active: bool,
    width: usize,
    block_index: usize,
) -> Vec<Line<'static>> {
    let mut lines = vec![tool_header(app, call, active, width, block_index)];
    let compose = call.is_compose();
    if call.running() {
        if compose
            && ((call.expanded && call.compose_view == ComposeView::Script)
                || (call.parent_id.is_none()
                    && !app.has_grouped_tools(&call.id)
                    && !call.script.is_empty()))
        {
            lines.extend(script_lines(call));
        }
        // A running program's own output is a placeholder until it finishes;
        // its lanes say more, unless the user asked for the output.
        if call.expanded && (call.expansion_explicit || !app.has_grouped_tools(&call.id)) {
            lines.extend(expanded_output_lines(call));
        }
        return lines;
    }
    if compose {
        lines.extend(completed_compose_lines(call));
    } else if call.expanded {
        lines.extend(expanded_output_lines(call));
    }
    lines
}

/// Where a nested call sits on its program's clock.
struct LaneClock {
    started: std::time::Instant,
    total_millis: u64,
}

fn lane_clock(app: &App, call: &ToolCall) -> Option<LaneClock> {
    call.started?;
    call.elapsed()?;
    let parent = app.tool_call(call.parent_id.as_deref()?)?;
    call.started?.checked_duration_since(parent.started?)?;
    Some(LaneClock {
        started: parent.started?,
        total_millis: parent.elapsed()?.max(1),
    })
}

/// A bar on the program's clock: where the call started, how long it ran,
/// and whether it is still going.
fn lane_bar(call: &ToolCall, clock: &LaneClock, track: usize) -> Vec<Span<'static>> {
    let (Some(started), Some(elapsed)) = (call.started, call.elapsed()) else {
        return Vec::new();
    };
    let offset = u64::try_from(started.saturating_duration_since(clock.started).as_millis())
        .unwrap_or(u64::MAX);
    let end = offset.saturating_add(elapsed);
    let total = clock.total_millis.max(end).max(1);
    let cell = |millis: u64| ((millis as f64 / total as f64) * track as f64) as usize;
    let mut start = cell(offset).min(track.saturating_sub(2));
    let mut stop = if call.running() {
        track
    } else {
        cell(end).max(start + 2).min(track)
    };
    if stop - start < 2 {
        start = stop.saturating_sub(2);
        stop = start + 2;
    }
    let (style, cap) = if call.running() {
        (Style::default().fg(theme::running_color()), "▶")
    } else if call.status == ToolCallStatus::Failed {
        (Style::default().fg(theme::error_color()), "╴")
    } else {
        (Style::default().fg(theme::success_color()), "╴")
    };
    vec![
        Span::raw(" ".repeat(start)),
        Span::styled(format!("╶{}{cap}", "━".repeat(stop - start - 2)), style),
        Span::raw(" ".repeat(track - stop)),
    ]
}

/// The one-word kind of a nested call, from the runtime's canonical title.
fn lane_kind(call: &ToolCall) -> (&'static str, bool) {
    let kind = match call.title.as_str() {
        "Running shell command" => "shell",
        "Editing file" => "edit",
        "Reading image" => "read",
        "Searching available tools" => "tool_search",
        "Fetching Kit documentation" => "docs",
        "Starting subagent" => "subagent",
        "Prompting subagent" => "prompt",
        "Forking session" => "fork",
        "Calling tool" => "tool",
        _ => return ("", false),
    };
    (kind, true)
}

/// A nested call as one lane of its program.
fn lane_line(
    app: &App,
    call: &ToolCall,
    active: bool,
    width: usize,
    clock: Option<LaneClock>,
) -> Line<'static> {
    const TRACK: usize = 16;
    let (glyph, style) = status_glyph(app, call);
    let (kind, canonical) = lane_kind(call);
    let mut left = vec![
        Span::styled("┃ ", theme::faint()),
        Span::styled(format!("{glyph} "), style),
    ];
    let title_style = theme::bold(if active {
        theme::accent_color()
    } else {
        theme::text_color()
    });
    if canonical {
        left.push(Span::styled(format!("{kind:<11}"), title_style));
    } else {
        left.push(Span::styled(
            format!("{:<11}", kind_label(&call.kind).trim()),
            theme::dim(),
        ));
        left.push(Span::styled(call.display_title().to_string(), title_style));
    }
    let mut right = Vec::new();
    if let Some(clock) = clock.filter(|_| width >= 56) {
        right.extend(lane_bar(call, &clock, TRACK));
        right.push(Span::raw("  "));
    }
    right.push(Span::styled(timing_label(call.elapsed()), theme::dim()));
    if !call.running() && call.status == ToolCallStatus::Failed {
        right.push(Span::styled(
            " failed",
            Style::default().fg(theme::error_color()),
        ));
    }
    if call.output_line_count() > 0 && !call.expanded {
        right.push(Span::styled(
            format!(" ▸ {}", call.output_line_count()),
            theme::faint(),
        ));
    }
    spread(left, right, width)
}

fn status_glyph(app: &App, call: &ToolCall) -> (String, Style) {
    match call.status {
        _ if call.running() => (
            theme::pulse(theme::Pulse::Tool, app.tick).to_string(),
            theme::bold(theme::running_color()),
        ),
        ToolCallStatus::Failed => ("✗".into(), theme::bold(theme::error_color())),
        _ => ("✓".into(), theme::bold(theme::success_color())),
    }
}

/// Source lines stay neutral; ACP owns tool lifecycle display.
fn script_lines(call: &ToolCall) -> Vec<Line<'static>> {
    let mut lines: Vec<_> = call
        .script
        .lines()
        .take(MAX_OUTPUT_ROWS)
        .map(|source| {
            let spans = vec![
                Span::styled("   ┃ ", theme::faint()),
                Span::styled(source.to_string(), theme::dim()),
            ];
            Line::from(spans)
        })
        .collect();
    let count = call.script.lines().count();
    if count > MAX_OUTPUT_ROWS {
        lines.push(Line::from(Span::styled(
            format!("   ┃ … {} more lines", count - MAX_OUTPUT_ROWS),
            theme::faint(),
        )));
    }
    lines
}

/// The output/script view chips for an opened program.
fn view_chips(view: ComposeView) -> Vec<Span<'static>> {
    let chip = |label: &'static str, selected: bool| {
        if selected {
            Span::styled(format!("[{label}]"), theme::bold(theme::accent_color()))
        } else {
            Span::styled(format!(" {label} "), theme::faint())
        }
    };
    vec![
        chip("output", view == ComposeView::Output),
        chip("script", view == ComposeView::Script),
    ]
}

fn completed_compose_lines(call: &ToolCall) -> Vec<Line<'static>> {
    if !call.expanded {
        return Vec::new();
    }
    let count = call.output_line_count();
    let mut left = vec![Span::styled("   ┃ ▾ ", theme::dim())];
    left.push(Span::styled(
        match call.compose_view {
            ComposeView::Output => format!("output · {count} {}", plural("line", count)),
            ComposeView::Script => "script".to_owned(),
        },
        theme::dim(),
    ));
    left.push(Span::raw("   "));
    left.extend(view_chips(call.compose_view));
    let mut lines = vec![Line::from(left)];
    match call.compose_view {
        ComposeView::Output => lines.extend(output_body(call)),
        ComposeView::Script => lines.extend(script_lines(call)),
    }
    lines
}

/// Raw tool output stays folded behind the header's line count: it is
/// machine-shaped, often thousands of lines, and unreadable inline. A click
/// or `^o` opens it.
fn expanded_output_lines(call: &ToolCall) -> Vec<Line<'static>> {
    let count = call.output_line_count();
    if count == 0 {
        return Vec::new();
    }
    let mut lines = vec![Line::from(vec![
        Span::styled("   ┃ ▾ ", theme::dim()),
        Span::styled(
            format!("output · {count} {}", plural("line", count)),
            theme::dim(),
        ),
    ])];
    lines.extend(output_body(call));
    lines
}

fn output_body(call: &ToolCall) -> Vec<Line<'static>> {
    let count = call.output_line_count();
    let mut lines: Vec<_> = call
        .output
        .iter()
        .take(MAX_OUTPUT_ROWS)
        .map(|line| {
            Line::from(vec![
                Span::styled("   ┃ ", theme::faint()),
                Span::styled(line.clone(), theme::dim()),
            ])
        })
        .collect();
    if count > MAX_OUTPUT_ROWS {
        lines.push(Line::from(Span::styled(
            format!("   ┃ … {} more lines", count - MAX_OUTPUT_ROWS),
            theme::faint(),
        )));
    }
    lines
}

fn plural(word: &str, count: usize) -> String {
    if count == 1 {
        word.to_string()
    } else {
        format!("{word}s")
    }
}

/// Glyph and title on the left; counts, timing, and the output fold on the
/// right. Nested calls render as lanes of their program instead.
fn tool_header(
    app: &App,
    call: &ToolCall,
    active: bool,
    width: usize,
    block_index: usize,
) -> Line<'static> {
    if call.parent_id.is_some() {
        return lane_line(app, call, active, width, lane_clock(app, call));
    }
    let (glyph, style) = status_glyph(app, call);
    let mut left = vec![Span::styled(format!("{glyph} "), style)];
    let kind = if call.is_compose() {
        ""
    } else {
        kind_label(&call.kind)
    };
    let mut meta = Vec::new();
    let (_, _, calls) = app.child_window(block_index);
    if calls > 0 {
        meta.push(format!("{calls} {}", plural("call", calls)));
    }
    meta.push(timing_label(call.elapsed()));
    let mut right = Vec::new();
    if call.backgrounded {
        if call.running() {
            right.push(Span::styled("◔ ", Style::default().fg(theme::warn_color())));
            right.push(Span::styled("background · ", theme::dim()));
        } else {
            right.push(Span::styled("↩ ", theme::faint()));
            right.push(Span::styled("background · ".to_owned(), theme::dim()));
        }
    }
    right.push(Span::styled(meta.join(" · "), theme::dim()));
    if !call.running() && call.status == ToolCallStatus::Failed {
        right.push(Span::styled(
            " failed",
            Style::default().fg(theme::error_color()),
        ));
    }
    let count = call.output_line_count();
    if count > 0 && !call.expanded {
        right.push(Span::styled(
            format!(" ▸ {count} {}", plural("line", count)),
            theme::faint(),
        ));
    }
    // The title gives way before the meta wraps onto a second row.
    let room = width
        .saturating_sub(2 + UnicodeWidthStr::width(kind) + 2 + spans_width(&right))
        .max(8);
    left.push(Span::styled(
        truncate_to_width(call.display_title(), room),
        theme::bold(if active {
            theme::accent_color()
        } else {
            theme::text_color()
        }),
    ));
    if !kind.is_empty() {
        left.push(Span::styled(kind.to_string(), theme::faint()));
    }
    spread(left, right, width)
}

/// Tool kinds worth naming; `other` reads as noise next to the tool's title.
fn kind_label(kind: &ToolKind) -> &'static str {
    match kind {
        ToolKind::Read => "  read",
        ToolKind::Edit => "  edit",
        ToolKind::Delete => "  delete",
        ToolKind::Move => "  move",
        ToolKind::Search => "  search",
        ToolKind::Execute => "  execute",
        ToolKind::Think => "  think",
        ToolKind::Fetch => "  fetch",
        ToolKind::SwitchMode => "  mode",
        _ => "",
    }
}

fn working_line(app: &App) -> Line<'static> {
    let label = match app.phase {
        Phase::Cancelling => "stopping",
        _ if app.compacting => "compacting context",
        _ if app
            .focus_call()
            .is_some_and(|call| call.running() && !call.backgrounded) =>
        {
            "running tools"
        }
        _ => "thinking",
    };
    Line::from(vec![
        Span::styled(
            format!("{} ", theme::pulse(theme::Pulse::Turn, app.tick)),
            theme::bold(theme::accent_color()),
        ),
        Span::styled(label.to_string(), theme::accent()),
        Span::styled(format!(" · {}", timing_label(app.elapsed())), theme::dim()),
    ])
}

fn truncate_to_width(text: &str, width: usize) -> String {
    let is_printable_ascii = |byte: &u8| (0x20..=0x7e).contains(byte);
    if text.len() <= width {
        if text.as_bytes().iter().all(is_printable_ascii) {
            return text.to_owned();
        }
    } else if text.as_bytes()[..width + 1].iter().all(is_printable_ascii) {
        if width == 0 {
            return String::new();
        }
        let content_width = width - 1;
        let mut truncated = String::with_capacity(content_width + '…'.len_utf8());
        truncated.push_str(&text[..content_width]);
        truncated.push('…');
        return truncated;
    }
    if UnicodeWidthStr::width(text) <= width {
        return text.to_string();
    }
    if width == 0 {
        return String::new();
    }

    let content_width = width.saturating_sub(1);
    let mut end = 0;
    for (index, grapheme) in text.grapheme_indices(true) {
        let candidate_end = index + grapheme.len();
        if UnicodeWidthStr::width(&text[..candidate_end]) > content_width {
            break;
        }
        end = candidate_end;
    }
    let mut truncated = String::with_capacity(end + '…'.len_utf8());
    truncated.push_str(&text[..end]);
    truncated.push('…');
    truncated
}

fn agent_duration(millis: u64) -> String {
    let mut duration = theme::duration(millis);
    if let Some(minutes_end) = duration.rfind('m').map(|index| index + 1)
        && duration[minutes_end..]
            .chars()
            .next()
            .is_some_and(|character| character.is_ascii_digit())
    {
        duration.insert(minutes_end, ' ');
    }
    duration
}

fn agent_lines(
    tree_row: &AgentTreeRow<'_>,
    show_vendor: bool,
    tick: usize,
    now_unix_ms: u64,
    width: usize,
) -> [Line<'static>; 3] {
    let row = tree_row.row;
    let failed = row.outcome == Some(GenerationOutcome::Failed)
        && row
            .generation_finished_at_unix_ms
            .is_some_and(|finished| now_unix_ms.saturating_sub(finished) < 4_000);
    let (glyph, glyph_style) = match row.status {
        SubagentStatus::Starting => (
            theme::pulse(theme::Pulse::Child, tick),
            Style::default().fg(theme::warn_color()),
        ),
        SubagentStatus::Working => (
            theme::pulse(theme::Pulse::Tool, tick),
            Style::default().fg(Color::Cyan),
        ),
        SubagentStatus::Idle | SubagentStatus::Removed if failed => {
            ("✗", Style::default().fg(theme::error_color()))
        }
        SubagentStatus::Idle | SubagentStatus::Removed => ("○", theme::dim()),
    };
    let ancestry = if tree_row.missing_parent {
        row.parent_name
            .as_ref()
            .map(|name| format!(" · via {name}"))
            .unwrap_or_default()
    } else {
        String::new()
    };
    let mut first_prefix = String::new();
    let mut second_prefix = String::new();
    if tree_row.depth == 0 {
        second_prefix.push_str(if tree_row.has_next_sibling {
            "│ "
        } else {
            "  "
        });
    } else {
        for has_next in &tree_row.ancestor_has_next_sibling {
            let connector = if *has_next { "│  " } else { "   " };
            first_prefix.push_str(connector);
            second_prefix.push_str(connector);
        }
        first_prefix.push_str(if tree_row.has_next_sibling {
            "├─ "
        } else {
            "└─ "
        });
        second_prefix.push_str(if tree_row.has_next_sibling {
            "│  "
        } else {
            "   "
        });
    }
    let mut first = vec![
        Span::styled(first_prefix.clone(), theme::faint()),
        Span::styled(format!("{glyph} "), glyph_style),
    ];
    if show_vendor {
        let (mark, mark_style) = theme::vendor_mark(row.vendor);
        first.push(Span::styled(format!("{mark} "), mark_style));
    }
    // Identity on the right: which harness and model, and which generation
    // the model can continue or fork.
    let mut identity = Vec::new();
    let harness = row.harness.trim_start_matches("acp.");
    if !harness.is_empty() && (harness != "kit" || show_vendor) {
        identity.push(harness.to_owned());
    }
    if let Some(model) = row.model.as_deref().filter(|model| !model.is_empty()) {
        identity.push(model.to_owned());
    }
    let generation = truncate_to_width(&format!("g{}", row.generation), width);
    let generation_width = UnicodeWidthStr::width(generation.as_str());
    // Reserve generation and the inter-column gap before budgeting either side.
    let gap = width.saturating_sub(generation_width).min(2);
    let mut prefix_room = width.saturating_sub(generation_width + gap);
    for span in &mut first {
        span.content = truncate_to_width(&span.content, prefix_room).into();
        prefix_room = prefix_room.saturating_sub(span.width());
    }
    let prefix_width = spans_width(&first);
    let identity_room = width.saturating_sub(prefix_width + 4 + gap + generation_width + 2);
    let identity = truncate_to_width(&identity.join(" · "), identity_room);
    let mut right = Vec::new();
    if !identity.is_empty() {
        right.push(Span::styled(identity, theme::faint()));
        right.push(Span::raw("  "));
    }
    right.push(Span::styled(generation, theme::faint()));
    let name_room = width.saturating_sub(prefix_width + spans_width(&right) + gap);
    first.push(Span::styled(
        truncate_to_width(&format!("{}{ancestry}", row.name), name_room),
        theme::text(),
    ));
    let used = spans_width(&first) + spans_width(&right);
    first.push(Span::raw(spaces(width.saturating_sub(used))));
    first.extend(right);
    let first = Line::from(first);

    let elapsed = (row.generation_started_at_unix_ms > 0).then(|| {
        let finished = row.generation_finished_at_unix_ms.unwrap_or(now_unix_ms);
        agent_duration(finished.saturating_sub(row.generation_started_at_unix_ms))
    });
    let second_prefix = truncate_to_width(&second_prefix, width);
    let prefix_width = UnicodeWidthStr::width(second_prefix.as_str());
    let idle = matches!(row.status, SubagentStatus::Idle) && !failed;
    let excerpt_room = width.saturating_sub(prefix_width);
    let excerpt: std::borrow::Cow<'static, str> = if idle {
        std::borrow::Cow::Owned(truncate_to_width("idle · resumable", excerpt_room))
    } else if failed {
        std::borrow::Cow::Owned(truncate_to_width("failed", excerpt_room))
    } else {
        std::borrow::Cow::Owned(collapse_whitespace_truncated(row.excerpt(), excerpt_room))
    };
    let second = Line::from(vec![
        Span::styled(second_prefix.clone(), theme::faint()),
        Span::styled(
            excerpt,
            if failed {
                Style::default().fg(theme::error_color())
            } else {
                theme::dim()
            },
        ),
    ]);
    let mut third = vec![Span::styled(second_prefix, theme::faint())];
    let mut tail = Vec::new();
    if let Some(usage) = row.usage {
        third.extend(agent_gauge(usage.used, usage.size));
        tail.push(compact(usage.used));
    }
    if !idle && let Some(elapsed) = elapsed {
        tail.push(elapsed);
    }
    if let Some(cost) = &row.cost {
        tail.push(cost_label(cost.amount, &cost.currency));
    }
    let used = spans_width(&third);
    third.push(Span::styled(
        truncate_to_width(&tail.join(" · "), width.saturating_sub(used)),
        theme::faint(),
    ));
    [first, second, Line::from(third)]
}

/// Collapses runs of whitespace to single spaces before truncating to
/// `max_width`. For printable-ASCII inputs (where every byte has width 1 and
/// no later character can contract an earlier ligature), stops at
/// `max_width + 1` bytes so long excerpts do not allocate a full copy.
fn collapse_whitespace_truncated(text: &str, max_width: usize) -> String {
    if max_width == 0 {
        return String::new();
    }
    let additive_ascii = text
        .bytes()
        .all(|byte| (0x20..=0x7e).contains(&byte) || byte.is_ascii_whitespace());
    let mut collapsed = String::with_capacity(if additive_ascii {
        max_width.saturating_add(4)
    } else {
        text.len()
    });
    let mut first = true;
    for word in text.split_whitespace() {
        if !first {
            collapsed.push(' ');
            if additive_ascii && collapsed.len() > max_width {
                break;
            }
        }
        first = false;
        if additive_ascii {
            let need = max_width.saturating_add(1).saturating_sub(collapsed.len());
            if word.len() >= need {
                collapsed.push_str(&word[..need]);
                break;
            }
            collapsed.push_str(word);
        } else {
            collapsed.push_str(word);
        }
    }
    truncate_to_width(&collapsed, max_width)
}

/// Six-cell context gauge for an agent row, followed by a space.
fn agent_gauge(used: u64, size: u64) -> [Span<'static>; 3] {
    const CELLS: usize = 6;
    const FILLED: &str = "▰▰▰▰▰▰";
    const EMPTY: &str = "▱▱▱▱▱▱";
    const GLYPH_BYTES: usize = "▰".len();
    let filled = used
        .saturating_mul(CELLS as u64)
        .checked_div(size)
        .unwrap_or(0)
        .min(CELLS as u64) as usize;
    let fill = Style::default().fg(if used.saturating_mul(10) >= size.saturating_mul(8) {
        theme::warn_color()
    } else {
        theme::running_color()
    });
    [
        Span::styled(&FILLED[..filled * GLYPH_BYTES], fill),
        Span::styled(&EMPTY[..(CELLS - filled) * GLYPH_BYTES], theme::faint()),
        Span::raw(" "),
    ]
}

fn draw_agents(frame: &mut Frame<'_>, app: &mut App, area: Rect) {
    let block = Panel::bordered()
        .border_type(BorderType::Rounded)
        .border_style(theme::faint())
        .title(Span::styled(
            if app.agents_keyboard_focus {
                " agents · ↑↓ Enter · Ctrl+G "
            } else {
                " agents "
            },
            theme::accent(),
        ));
    let inner = block.inner(area);
    frame.render_widget(block, area);

    let row_area_height = inner.height.saturating_sub(1);
    let visible_rows = usize::from(row_area_height / 3);
    app.set_agents_viewport(area, visible_rows);
    let now = kit_core::events::now_millis();
    let show_vendor = !app.agents_all_kit();
    let selected = app.agents_selected.as_deref();
    let mut y = inner.y;
    let max_y = inner.y.saturating_add(row_area_height);
    if inner.width > 0 {
        let buf = frame.buffer_mut();
        for row in app
            .agent_tree_rows()
            .into_iter()
            .skip(app.agents_scroll())
            .take(visible_rows)
        {
            let lines = agent_lines(&row, show_vendor, app.tick, now, inner.width as usize);
            let is_selected = selected == Some(row.row.id.as_str());
            let row_style = if is_selected {
                Style::default().add_modifier(Modifier::REVERSED)
            } else {
                Style::default()
            };
            for line in lines {
                if y >= max_y {
                    break;
                }
                if is_selected {
                    buf.set_style(Rect::new(inner.x, y, inner.width, 1), row_style);
                }
                draw_line_truncated(buf, inner.x, y, row_style, &line.spans, inner.width);
                y += 1;
            }
        }
    }

    if inner.height > 0 {
        let counts = app.agent_counts();
        let mut parts = vec![format!(
            "{} {}",
            counts.total,
            plural("agent", counts.total)
        )];
        if counts.starting > 0 {
            parts.push(format!("{} starting", counts.starting));
        }
        if counts.working > 0 {
            parts.push(format!("{} working", counts.working));
        }
        if counts.idle > 0 {
            parts.push(format!("{} idle", counts.idle));
        }
        let costs = app
            .subagent_cost_totals()
            .into_iter()
            .map(|(currency, amount)| cost_label(amount, &currency))
            .collect::<Vec<_>>();
        let footer = Rect {
            y: inner.y + inner.height - 1,
            height: 1,
            ..inner
        };
        let footer_line = spread(
            vec![Span::styled(parts.join(" · "), theme::faint())],
            if costs.is_empty() {
                Vec::new()
            } else {
                vec![Span::styled(costs.join(" + "), theme::dim())]
            },
            inner.width as usize,
        );
        draw_line_truncated(
            frame.buffer_mut(),
            footer.x,
            footer.y,
            footer_line.style,
            &footer_line.spans,
            footer.width,
        );
    }
}

fn draw_logs(frame: &mut Frame<'_>, app: &App, area: Rect) {
    let block = Panel::bordered()
        .border_type(BorderType::Rounded)
        .border_style(theme::faint())
        .title(Span::styled(" agent log ", theme::dim()));
    let inner = block.inner(area);
    frame.render_widget(block, area);
    let height = inner.height as usize;
    if height == 0 || inner.width == 0 {
        return;
    }
    let buf = frame.buffer_mut();
    let style = theme::faint();
    if app.logs.is_empty() {
        let span = [Span::styled("no diagnostics yet", style)];
        draw_line_truncated(
            buf,
            inner.x,
            inner.y + inner.height - 1,
            Style::default(),
            &span,
            inner.width,
        );
        return;
    }
    let count = app.logs.len().min(height);
    let start_idx = app.logs.len() - count;
    let start_y = inner.y + (height - count) as u16;
    for (offset, line) in app.logs[start_idx..].iter().enumerate() {
        let span = [Span::styled(line.as_str(), style)];
        draw_line_truncated(
            buf,
            inner.x,
            start_y + offset as u16,
            Style::default(),
            &span,
            inner.width,
        );
    }
}

/// Whether the dock shows an agents summary: the panel is hidden by width.
fn dock_agents_row(app: &App, narrow: bool) -> bool {
    narrow && app.show_agents() && app.agent_counts().total > 0
}

/// Content rows the dock may take before it windows its entries.
const MAX_DOCK_ROWS: usize = 4;

fn dock_entry_count(app: &App, narrow: bool) -> usize {
    usize::from(app.pending_fork_checkout.is_some())
        + app.background_call_count()
        + usize::from(dock_agents_row(app, narrow))
        + app.pending_prompts.len()
}

/// Rows for everything alive outside the current turn, plus a hairline.
fn dock_rows(app: &App, narrow: bool) -> usize {
    let rows = dock_entry_count(app, narrow).min(MAX_DOCK_ROWS);
    if rows == 0 { 0 } else { rows + 1 }
}

/// Background programs, an agents summary when the panel cannot fit, and
/// steers waiting for injection sit above the composer so nothing that is
/// still running can scroll away. The dock is capped; when it overflows it
/// windows around the selected entry and says how many rows are hidden.
fn draw_dock(frame: &mut Frame<'_>, app: &App, area: Rect, narrow: bool) {
    let visible = area.height as usize;
    if visible == 0 {
        return;
    }
    let width = area.width as usize;
    let mut entries: Vec<(Line<'static>, bool)> = Vec::new();
    if let Some(pending) = &app.pending_fork_checkout {
        if pending.revoked {
            let hint = "esc restore draft ";
            let right = vec![Span::styled(hint, theme::faint())];
            let left = vec![
                Span::styled(" ↳ ", Style::default().fg(theme::warn_color())),
                Span::styled(
                    "branch point unavailable",
                    Style::default().fg(theme::warn_color()),
                ),
            ];
            entries.push((spread(left, right, width), true));
        } else {
            let hint = if width >= 54 {
                "enter fork & send · esc cancel "
            } else {
                "↵ send · esc cancel "
            };
            let right = vec![Span::styled(hint, theme::faint())];
            let right_width = spans_width(&right);
            let prefix = " ↳ branch before ";
            let room = width
                .saturating_sub(UnicodeWidthStr::width(prefix) + right_width + 4)
                .max(6);
            let left = vec![
                Span::styled(" ↳ ", theme::accent()),
                Span::styled("branch before ", theme::dim()),
                Span::styled(
                    format!("\"{}\"", truncate_to_width(&pending.anchor_preview, room)),
                    theme::bold(theme::text_color()),
                ),
            ];
            entries.push((spread(left, right, width), true));
        }
    }
    for call in app.background_calls_iter() {
        let focused = app.focus_call().is_some_and(|focus| focus.id == call.id);
        let mut right = vec![Span::styled(timing_label(call.elapsed()), theme::dim())];
        if focused {
            right.push(Span::styled("   ^k stop", theme::faint()));
        }
        right.push(Span::raw(" "));
        let room = width.saturating_sub(15 + spans_width(&right) + 2).max(8);
        let left = vec![
            Span::styled(" ◔ ", Style::default().fg(theme::warn_color())),
            Span::styled("background  ", theme::dim()),
            Span::styled(
                truncate_to_width(call.display_title(), room),
                theme::bold(if focused {
                    theme::accent_color()
                } else {
                    theme::text_color()
                }),
            ),
        ];
        // While the queue has focus the selected steer is what keys act on.
        entries.push((spread(left, right, width), focused && !app.queue_focused));
    }
    if dock_agents_row(app, narrow) {
        let counts = app.agent_counts();
        let active = counts.starting + counts.working;
        let (glyph, style) = if active > 0 {
            (
                theme::pulse(theme::Pulse::Child, app.tick),
                Style::default().fg(theme::running_color()),
            )
        } else {
            ("○", theme::dim())
        };
        let mut parts = vec![format!(
            "{} {}",
            counts.total,
            plural("agent", counts.total)
        )];
        if counts.working > 0 {
            parts.push(format!("{} working", counts.working));
        }
        if counts.starting > 0 {
            parts.push(format!("{} starting", counts.starting));
        }
        if counts.idle > 0 {
            parts.push(format!("{} idle", counts.idle));
        }
        entries.push((
            spread(
                vec![
                    Span::styled(format!(" {glyph} "), style),
                    Span::styled("agents  ", theme::dim()),
                    Span::styled(parts.join(" · "), theme::text()),
                ],
                vec![Span::styled("^r panel ", theme::faint())],
                width,
            ),
            false,
        ));
    }
    entries.extend(pending_prompt_lines(app, width));

    let mut lines = vec![Line::from(Span::styled("╌".repeat(width), theme::faint()))];
    let cap = visible.saturating_sub(1);
    let total = entries.len();
    if total <= cap {
        lines.extend(entries.into_iter().map(|(line, _)| line));
    } else if cap > 0 {
        // Keep the selected entry on screen; otherwise favour the newest,
        // which is what the keys act on. One row says what is hidden.
        let selected = entries
            .iter()
            .position(|(_, selected)| *selected)
            .unwrap_or(total - 1);
        let start = selected.saturating_sub(cap - 1).min(total - cap);
        let end = start + cap;
        let hidden = total - cap + usize::from(cap > 1);
        let indicator = Line::from(Span::styled(
            format!("   … {hidden} more in the dock"),
            theme::faint(),
        ));
        let mut window: Vec<Line<'static>> = entries
            .into_iter()
            .skip(start)
            .take(cap)
            .map(|(line, _)| line)
            .collect();
        if cap > 1 {
            let slot = if selected == end - 1 { 0 } else { cap - 1 };
            window[slot] = indicator;
        }
        lines.extend(window);
    }
    frame.render_widget(Paragraph::new(lines), area);
}

fn pending_prompt_lines(app: &App, width: usize) -> Vec<(Line<'static>, bool)> {
    let selected = app
        .pending_prompts
        .iter()
        .position(|pending| app.selected_prompt.as_ref() == Some(&pending.id));
    app.pending_prompts
        .iter()
        .enumerate()
        .map(|(index, pending)| {
            let text = pending
                .prompt
                .text
                .split_whitespace()
                .collect::<Vec<_>>()
                .join(" ");
            let is_selected = selected == Some(index);
            let delivery = match pending.delivery {
                Some(super::wire::PromptDelivery::Steer) => "steer",
                Some(super::wire::PromptDelivery::Queue) => "queue",
                _ => "prompt",
            };
            let state = match pending.status {
                super::app::PendingPromptStatus::Waiting => "pending",
                super::app::PendingPromptStatus::Cancelling => "cancelling",
                super::app::PendingPromptStatus::Draft => "unsent draft",
                super::app::PendingPromptStatus::OutcomeUnknown => "outcome unknown",
            };
            let left = vec![
                Span::styled(
                    if is_selected { " ▶ " } else { " ⇥ " },
                    theme::bold(theme::user_color()),
                ),
                Span::styled(format!("{delivery} {}  ", index + 1), theme::dim()),
                Span::styled(text, theme::bold(theme::text_color())),
            ];
            let right = vec![Span::styled(
                if is_selected {
                    format!("{state} [{}/{}] ", index + 1, app.pending_prompts.len())
                } else if app.queue_focused {
                    format!("{state} ")
                } else {
                    format!("{state} · f2 ")
                },
                theme::faint(),
            )];
            (spread(left, right, width), is_selected)
        })
        .collect()
}

fn draw_start_prompt(
    frame: &mut Frame<'_>,
    app: &App,
    area: Rect,
    prewrapped: (usize, &[(usize, usize)], (usize, usize)),
) -> PromptViewport {
    let inner = draw_start_prompt_frame(frame, area);
    let [input, _, metadata] = Layout::vertical([
        Constraint::Min(1),
        Constraint::Length(1),
        Constraint::Length(1),
    ])
    .areas(inner);
    let viewport = draw_prompt_editor(frame, app, input, theme::dim(), prewrapped);

    let metadata = Rect {
        x: metadata.x + 2,
        width: metadata.width.saturating_sub(2),
        ..metadata
    };
    if app.session_setup.is_some() {
        return viewport;
    }
    let mut line = Line::from(vec![
        Span::styled(app.provider.clone(), theme::accent()),
        Span::styled("  ·  ", theme::dim()),
        Span::styled(app.model.clone(), theme::text()),
        Span::styled("  ·  ", theme::dim()),
        Span::styled(format!("effort {}", app.reasoning_effort), theme::dim()),
    ]);
    for (&id, &enabled) in &app.execution_modes {
        let badge = Span::styled(format!("  ·  {id}"), theme::accent());
        if enabled && line.width() + badge.width() <= usize::from(metadata.width) {
            line.spans.push(badge);
        }
    }
    frame.render_widget(Paragraph::new(line), metadata);
    viewport
}

fn draw_command_popup(frame: &mut Frame<'_>, app: &App, anchor: Rect) {
    let commands = app.command_completions();
    let rows = commands
        .iter()
        .map(|command| {
            Line::from(vec![
                Span::styled(command.name.clone(), theme::accent()),
                Span::styled("  ".to_string(), theme::text()),
                Span::styled(command.description.clone(), theme::faint()),
            ])
        })
        .collect();
    draw_completion_popup(
        frame,
        anchor,
        CompletionPopup {
            title: " commands ",
            rows,
            selected: Some(app.command_completion_selected),
            footer: None,
            max_rows: 7,
            max_width: u16::MAX,
            prefer_below: false,
        },
    );
}

fn draw_prompt(
    frame: &mut Frame<'_>,
    app: &App,
    area: Rect,
    prewrapped: (usize, &[(usize, usize)], (usize, usize)),
) -> PromptViewport {
    let border = if app.phase == Phase::Working && (app.can_steer || app.can_queue)
        || app.phase == Phase::Idle
    {
        Style::default().fg(theme::accent_color())
    } else {
        theme::faint()
    };
    let title = if app.phase == Phase::Working && app.can_steer {
        Line::from(Span::styled(" steer ", theme::accent()))
    } else if app.phase == Phase::Working && app.can_queue {
        Line::from(Span::styled(" queue ", theme::accent()))
    } else if app.phase == Phase::Idle
        && let Some(pending) = &app.pending_fork_checkout
    {
        if pending.revoked {
            Line::from(Span::styled(
                " branch unavailable ",
                Style::default().fg(theme::warn_color()),
            ))
        } else {
            Line::from(Span::styled(" branch prompt ", theme::accent()))
        }
    } else if app.phase == Phase::Idle {
        Line::from(Span::styled(" message ", theme::faint()))
    } else {
        Line::default()
    };
    let block = Panel::bordered()
        .title(title)
        .border_type(BorderType::Rounded)
        .border_style(border);
    let inner = block.inner(area);
    frame.render_widget(block, area);
    draw_prompt_editor(frame, app, inner, theme::faint(), prewrapped)
}

fn draw_start_prompt_frame(frame: &mut Frame<'_>, area: Rect) -> Rect {
    let surface = theme::composer();
    frame.render_widget(Panel::default().style(surface), area);
    if area.width >= 2
        && area.height >= 2
        && let Some(color) = surface.bg
    {
        let corner = Style::default().fg(color).bg(Color::Reset);
        let y = area.y + area.height - 1;
        let buf = frame.buffer_mut();
        if y < buf.area.bottom() {
            if area.x < buf.area.right() {
                buf[(area.x, y)].set_symbol("▜").set_style(corner);
            }
            let right_x = area.x + area.width - 1;
            if right_x < buf.area.right() {
                buf[(right_x, y)].set_symbol("▛").set_style(corner);
            }
        }
    }
    let inner = Rect {
        x: area.x + 1,
        y: area.y + 1,
        width: area.width.saturating_sub(2),
        height: area.height.saturating_sub(2),
    };
    let rainbow = Rect { height: 1, ..area };
    draw_rainbow_line(frame.buffer_mut(), rainbow, "▔");
    inner
}

fn draw_prompt_editor(
    frame: &mut Frame<'_>,
    app: &App,
    area: Rect,
    placeholder_style: Style,
    prewrapped: (usize, &[(usize, usize)], (usize, usize)),
) -> PromptViewport {
    let [gutter, field] =
        Layout::horizontal([Constraint::Length(2), Constraint::Min(1)]).areas(area);
    if !gutter.is_empty() {
        let buf = frame.buffer_mut();
        if gutter.x < buf.area.right() && gutter.y < buf.area.bottom() {
            buf[(gutter.x, gutter.y)]
                .set_symbol("›")
                .set_style(theme::bold(theme::accent_color()));
        }
    }

    let height = field.height as usize;
    let field_width = field.width as usize;
    let fallback;
    let (ranges, (cursor_row, cursor_column)) = if field_width == prewrapped.0 {
        (prewrapped.1, prewrapped.2)
    } else {
        fallback = app.editor.row_ranges_with_cursor(field_width);
        (fallback.0.as_slice(), fallback.1)
    };
    // Keep the cursor's row on screen when the prompt is taller than the box.
    let first = cursor_row.saturating_sub(height.saturating_sub(1));
    let visible_end = first.saturating_add(height).min(ranges.len());
    if !field.is_empty() {
        let buf = frame.buffer_mut();
        if app.editor.text().is_empty() {
            let placeholder = [Span::styled(
                if app.phase == Phase::Working && app.can_steer {
                    "steer kit…"
                } else if app.phase == Phase::Working && app.can_queue {
                    "queue a prompt…"
                } else {
                    "message kit…"
                },
                placeholder_style,
            )];
            draw_line_truncated(
                buf,
                field.x,
                field.y,
                Style::default(),
                &placeholder,
                field.width,
            );
        } else {
            let lines = prompt_lines_for_ranges(
                &ranges[first..visible_end],
                app.editor.text(),
                &app.available_commands,
                !app.auth_methods.is_empty(),
            );
            for (row, line) in lines.iter().enumerate().take(height) {
                draw_line_truncated(
                    buf,
                    field.x,
                    field.y + row as u16,
                    line.style,
                    &line.spans,
                    field.width,
                );
            }
        }
    }
    if !app.queue_focused && !app.agents_keyboard_focus {
        frame.set_cursor_position(Position::new(
            field.x
                + u16::try_from(cursor_column)
                    .unwrap_or(0)
                    .min(field.width.saturating_sub(1)),
            field.y + u16::try_from(cursor_row - first).unwrap_or(0),
        ));
    }
    PromptViewport {
        field,
        first_row: first,
    }
}

#[cfg(test)]
fn prompt_lines<'a>(
    rows: Vec<String>,
    input: &'a str,
    available_commands: &[command::Command],
    login_available: bool,
) -> Vec<Line<'a>> {
    let mut offset = 0;
    let ranges: Vec<(usize, usize)> = rows
        .into_iter()
        .map(|row| {
            let start = input[offset..].find(&row).map_or(offset, |at| offset + at);
            let end = start + row.len();
            offset = end;
            (start, end)
        })
        .collect();
    prompt_lines_for_ranges(&ranges, input, available_commands, login_available)
}

fn prompt_lines_for_ranges<'a>(
    ranges: &[(usize, usize)],
    input: &'a str,
    available_commands: &[command::Command],
    login_available: bool,
) -> Vec<Line<'a>> {
    if ranges.is_empty() {
        return Vec::new();
    }
    let mut highlights = command::known_token(input, available_commands, login_available)
        .into_iter()
        .collect::<Vec<_>>();
    // Scan `@` mentions only across the visible byte slice (expanded to
    // enclosing whitespace so tokens wrapped across soft breaks stay highlighted).
    let raw_start = ranges.iter().map(|&(start, _)| start).min().unwrap_or(0);
    let raw_end = ranges.iter().map(|&(_, end)| end).max().unwrap_or(0);
    let scan_start = input[..raw_start]
        .rfind(char::is_whitespace)
        .map_or(0, |index| {
            index + input[index..].chars().next().map_or(0, char::len_utf8)
        });
    let scan_end = input[raw_end..]
        .find(char::is_whitespace)
        .map_or(input.len(), |offset| raw_end + offset);
    if input[scan_start..scan_end].contains('@') {
        highlights.extend(input[scan_start..scan_end].char_indices().filter_map(
            |(rel_start, character)| {
                let start = scan_start + rel_start;
                if character != '@'
                    || start > 0
                        && !input[..start]
                            .chars()
                            .next_back()
                            .is_some_and(char::is_whitespace)
                {
                    return None;
                }
                let end = input[start..]
                    .char_indices()
                    .skip(1)
                    .find_map(|(offset, character)| {
                        character.is_whitespace().then_some(start + offset)
                    })
                    .unwrap_or(input.len());
                Some(start..end)
            },
        ));
    }
    ranges
        .iter()
        .map(|&(start, end)| {
            let mut spans = Vec::new();
            let mut cursor = start;
            for range in highlights
                .iter()
                .filter(|range| range.start < end && range.end > start)
            {
                let highlighted_start = range.start.max(start).max(cursor);
                let highlighted_end = range.end.min(end);
                if cursor < highlighted_start {
                    spans.push(Span::styled(
                        &input[cursor..highlighted_start],
                        theme::text(),
                    ));
                }
                if highlighted_start < highlighted_end {
                    spans.push(Span::styled(
                        &input[highlighted_start..highlighted_end],
                        theme::accent(),
                    ));
                }
                cursor = highlighted_end;
            }
            if cursor < end {
                spans.push(Span::styled(&input[cursor..end], theme::text()));
            }
            Line::from(spans)
        })
        .collect()
}

fn draw_status(frame: &mut Frame<'_>, app: &App, area: Rect) {
    if let Some(setup) = app.session_setup {
        let message = match setup {
            SessionSetup::Loading => " Loading model…  ⏎ send when ready",
            SessionSetup::Failed => " Not sent · ^y copy draft · ^c exit",
        };
        frame.render_widget(Paragraph::new(message).style(theme::text()), area);
        return;
    }
    let mut left = match app.phase {
        Phase::Idle => vec![Span::styled(" ready", theme::dim())],
        Phase::Cancelling => vec![
            Span::styled(
                format!(" {} ", theme::pulse(theme::Pulse::Status, app.tick)),
                Style::default().fg(theme::warn_color()),
            ),
            Span::styled("stopping", Style::default().fg(theme::warn_color())),
        ],
        Phase::Blocked => vec![Span::styled(
            " waiting for input",
            Style::default().fg(theme::warn_color()),
        )],
        Phase::Working => vec![
            Span::styled(
                format!(" {} ", theme::pulse(theme::Pulse::Status, app.tick)),
                Style::default().fg(theme::accent_color()),
            ),
            Span::styled("working", theme::bold(theme::accent_color())),
            Span::styled(format!(" {}", timing_label(app.elapsed())), theme::dim()),
        ],
    };
    if let Some(status) = &app.gateway_status {
        left = vec![Span::styled(
            format!(" {status}"),
            Style::default().fg(theme::warn_color()),
        )];
    }
    let counts = app.agent_counts();
    let active_agents = counts.starting + counts.working;
    if active_agents > 0 {
        left.push(Span::styled(
            format!(" · {active_agents} {}", plural("agent", active_agents)),
            theme::dim(),
        ));
    }
    let background = app.background_call_count();
    if background > 0 {
        left.push(Span::styled(
            format!(" · {background} background"),
            theme::dim(),
        ));
    }
    if let Some(toast) = app.toast_text() {
        left.push(Span::styled("  ", theme::dim()));
        left.push(Span::styled(
            toast,
            Style::default().fg(theme::warn_color()),
        ));
    }
    let working_hints;
    let hints = if !app.elicitations.is_empty() {
        ""
    } else if app.queue_focused && !app.pending_prompts.is_empty() {
        let selection = app
            .pending_prompts
            .iter()
            .find(|pending| app.selected_prompt.as_ref() == Some(&pending.id));
        match selection.map(|pending| pending.status) {
            Some(
                super::app::PendingPromptStatus::Draft
                | super::app::PendingPromptStatus::OutcomeUnknown,
            ) => "↑/↓ select   ⏎ recall draft   ⌫/del discard   esc back ",
            Some(super::app::PendingPromptStatus::Waiting) => {
                "↑/↓ select   ⌫/del cancel request   esc back "
            }
            _ => "↑/↓ select   esc back ",
        }
    } else if app.queue_handoff {
        "queue closed · type / ←→ / esc to continue "
    } else if app.phase == Phase::Working {
        let stop = app
            .focus_call()
            .is_some_and(|call| call.backgrounded && call.running());
        let mut buf = String::with_capacity(96);
        let mut push_key = |key: &str| {
            if !buf.is_empty() {
                buf.push_str("   ");
            }
            buf.push_str(key);
        };
        if app.can_steer {
            push_key("⏎ steer");
        } else if app.can_queue {
            push_key("⏎ queue");
        }
        if !app.pending_prompts.is_empty() {
            push_key("F2 queue");
        }
        push_key("esc interrupt");
        if stop {
            push_key("^k stop");
        }
        for key in ["⌘b background", "^t reasoning", "^r agents"] {
            push_key(key);
        }
        buf.push(' ');
        working_hints = buf;
        working_hints.as_str()
    } else if !app.pending_prompts.is_empty() {
        "F2 queue   ⏎ send   ⇧⏎ newline "
    } else if app.phase == Phase::Idle
        && app
            .focus_call()
            .is_some_and(|call| call.backgrounded && call.running())
    {
        "⏎ send   ^k stop   ^r agents   ^t reasoning   ^l log "
    } else {
        "⏎ send   ⇧⏎ newline   ^r agents   ^t reasoning   ^l log   ^c quit "
    };
    let selection_hints;
    let hints = if app.selection.is_some() {
        selection_hints = format!(
            "{}   {hints}",
            selection_copy_hint(app.command_copy_observed)
        );
        selection_hints.as_str()
    } else {
        hints
    };
    let used: usize = left.iter().map(|span| span.content.chars().count()).sum();

    let hint_width = hints.chars().count();
    let (hints, final_hint_width) = if used + hint_width + 1 > area.width as usize {
        // Drop hints from the right until the phase stays readable.
        let mut trimmed = hints.trim_end().to_owned();
        while used + trimmed.chars().count() + 2 > area.width as usize
            && let Some(cut) = trimmed.rfind("   ")
        {
            trimmed.truncate(cut);
        }
        trimmed.push(' ');
        let width = trimmed.chars().count();
        (std::borrow::Cow::Owned(trimmed), width)
    } else {
        (std::borrow::Cow::Borrowed(hints), hint_width)
    };
    let gap = (area.width as usize)
        .saturating_sub(used + final_hint_width)
        .max(1);
    left.push(Span::styled(spaces(gap), theme::dim()));
    left.push(Span::styled(hints, theme::dim()));
    let buf = frame.buffer_mut();
    buf.set_style(area, theme::bar());
    draw_line_truncated(buf, area.x, area.y, theme::bar(), &left, area.width);
}

fn percent(used: u64, size: u64) -> String {
    if size == 0 {
        return "?%".to_owned();
    }
    format!("{:.1}%", used as f64 * 100.0 / size as f64)
}

/// Token counts read better rounded: `128k` beats `128000`.
fn compact(value: u64) -> String {
    if value >= 1_000_000 {
        format!("{:.1}m", value as f64 / 1_000_000.0)
    } else if value >= 1_000 {
        format!("{}k", value / 1_000)
    } else {
        value.to_string()
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unreachable,
    clippy::disallowed_methods,
    clippy::disallowed_macros
)]
mod tests {
    use agent_client_protocol::v2::schema::{
        IdleStateUpdate, RunningStateUpdate, StateUpdate, StopReason,
    };
    use std::{
        cell::RefCell,
        io::{self, Write},
        path::PathBuf,
        rc::Rc,
        time::Duration,
    };

    use agent_client_protocol::v2::schema::ToolKind;
    use base64::Engine as _;
    use crossterm::event::{KeyCode, KeyEvent, KeyModifiers, MouseEvent, MouseEventKind};
    use ratatui::{Terminal, backend::TestBackend};
    use ratatui_image::picker::Picker;
    use unicode_width::UnicodeWidthStr;

    use super::{
        ImageRuntime, MAX_PROMPT_ROWS, agent_lines, body_layout, draw, draw_agents,
        model_dialog_viewport, native_links_obscured, prompt_lines,
        refresh_transcript_cache_with_images, truncate_to_width, user_block_rows, user_line,
    };
    use crate::{
        app::{
            Action, AgentRow, AgentTreeRow, App, Block, EffortChoice, EffortDialog,
            FilePickerDialog, FilePickerStatus, ModelDialog, Phase, SessionDialog, SessionRename,
            Update, UserImage, UserMessage,
        },
        hyperlinks::{self, FrameLinks, HyperlinkBackend},
    };
    use kit_core::{
        events::{GenerationOutcome, RuntimeEvent, SubagentStatus},
        file_search::FileMatch,
    };

    #[derive(Clone, Default)]
    struct Capture(Rc<RefCell<Vec<u8>>>);

    impl Write for Capture {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0.borrow_mut().extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    impl Capture {
        fn bytes(&self) -> Vec<u8> {
            self.0.borrow().clone()
        }

        fn clear(&self) {
            self.0.borrow_mut().clear();
        }
    }

    fn refresh_transcript_cache(app: &mut App, width: usize) {
        let mut images = ImageRuntime::disabled();
        refresh_transcript_cache_with_images(app, &mut images, width);
    }

    fn test_agent(
        name: &str,
        status: SubagentStatus,
        outcome: Option<GenerationOutcome>,
        parent_name: Option<&str>,
        task: &str,
    ) -> AgentRow {
        AgentRow {
            id: format!("id-{name}"),
            name: name.into(),
            status,
            outcome,
            generation: 1,
            task: task.into(),
            parent_id: parent_name.map(|_| "parent-id".into()),
            parent_name: parent_name.map(Into::into),
            harness: "acp.kit".into(),
            vendor: kit_core::events::HarnessVendor::Kit,
            model: Some("test".into()),
            created_at_unix_ms: 1_000,
            generation_started_at_unix_ms: 2_000,
            generation_finished_at_unix_ms: None,
            usage: None,
            cost: None,
            activity: Default::default(),
            focus_can_steer: false,
        }
    }

    fn tree_row(
        row: &AgentRow,
        ancestor_has_next_sibling: Vec<bool>,
        has_next_sibling: bool,
        missing_parent: bool,
    ) -> AgentTreeRow<'_> {
        AgentTreeRow {
            row,
            depth: ancestor_has_next_sibling.len(),
            ancestor_has_next_sibling,
            has_next_sibling,
            missing_parent,
        }
    }

    fn line_text(line: &ratatui::text::Line<'_>) -> String {
        line.spans
            .iter()
            .map(|span| span.content.as_ref())
            .collect()
    }

    fn assert_cached_block_rows_equal(
        cached: &super::CachedTranscriptBlock,
        expected: &[super::CachedTranscriptRow],
    ) {
        assert_eq!(cached.rows.len(), expected.len());
        if cached.prefix_open_fence.is_none() {
            assert_eq!(cached.open_fence_end, None);
        }
        for (index, (actual, expected)) in cached.rows.iter().zip(expected).enumerate() {
            assert_eq!(actual.0, expected.0);
            assert_eq!(actual.1.0, expected.1.0);
            let resolved = cached.resolved_code_hit(index);
            assert_eq!(
                resolved.as_ref().map(|hit| (hit.block, &hit.range)),
                expected.1.1.as_ref().map(|hit| (hit.block, &hit.range))
            );
            if cached.prefix_open_fence.is_none() {
                assert_eq!(
                    actual.1.1.as_ref().map(|hit| (hit.block, &hit.range)),
                    expected.1.1.as_ref().map(|hit| (hit.block, &hit.range))
                );
            }
            assert_eq!(actual.1.2, expected.1.2);
            assert_eq!(actual.2, expected.2);
            assert_eq!(actual.3, expected.3);
        }
    }

    fn assert_transcript_rows_equal(
        actual: &[super::CachedTranscriptRow],
        expected: &[super::CachedTranscriptRow],
    ) {
        assert_eq!(actual.len(), expected.len());
        for (actual, expected) in actual.iter().zip(expected) {
            assert_eq!(actual.0, expected.0);
            assert_eq!(actual.1.0, expected.1.0);
            assert_eq!(
                actual.1.1.as_ref().map(|hit| (hit.block, &hit.range)),
                expected.1.1.as_ref().map(|hit| (hit.block, &hit.range))
            );
            assert_eq!(actual.1.2, expected.1.2);
            assert_eq!(actual.2, expected.2);
            assert_eq!(actual.3, expected.3);
        }
    }

    #[test]
    #[ignore = "manual transcript history and streamed append performance probe"]
    fn transcript_history_streaming_perf_probe() {
        let mut app = App::new(
            PathBuf::from("/tmp/kit"),
            "test".into(),
            "test".into(),
            "0:0".into(),
        );
        let mut images = ImageRuntime::disabled();
        for index in 0..10_000 {
            app.apply(Update::AgentMessage {
                id: index.to_string(),
                text: "Historical response.\nSecond line.".into(),
                append: false,
            });
        }
        let start = std::time::Instant::now();
        refresh_transcript_cache_with_images(&mut app, &mut images, 80);
        eprintln!("history layout: {:?}", start.elapsed());
        for size in [100, 1_000] {
            for (name, chunk) in [
                ("plain", "Another complete streamed line.\n"),
                ("markdown-first", "# Heading\n- **formatted text**\n"),
                ("unfinished-long-line", "another word "),
                ("fenced-first-fallback", "```rust\nlet value = 1;\n"),
            ] {
                let mut times = Vec::new();
                for full in [false, true] {
                    let id = format!("probe-{name}-{size}-{full}");
                    app.apply(Update::AgentMessage {
                        id: id.clone(),
                        text: chunk.repeat(size),
                        append: false,
                    });
                    refresh_transcript_cache_with_images(&mut app, &mut images, 80);
                    let index = app.blocks.len() - 1;
                    let start = std::time::Instant::now();
                    for _ in 0..100 {
                        app.apply(Update::AgentMessage {
                            id: id.clone(),
                            text: chunk.into(),
                            append: true,
                        });
                        if full {
                            // Use the production full renderer on the same warmed source.
                            std::hint::black_box(super::transcript_block_rows(
                                &app, index, 80, false,
                            ));
                        } else {
                            refresh_transcript_cache_with_images(&mut app, &mut images, 80);
                        }
                    }
                    times.push(start.elapsed());
                }
                eprintln!(
                    "warm append {name} initial_chunks={size}: cached={:?}, full={:?}",
                    times[0], times[1]
                );
            }
        }
        let start = std::time::Instant::now();
        refresh_transcript_cache_with_images(&mut app, &mut images, 40);
        eprintln!("history resize: {:?}", start.elapsed());
        for index in 0..100 {
            app.apply(Update::ToolStarted {
                id: format!("animated-{index}"),
                title: "compose".into(),
                kind: ToolKind::Other,
                script: Some("value = 1\n".repeat(30)),
                backgrounded: true,
            });
        }
        app.viewport = 24;
        refresh_transcript_cache_with_images(&mut app, &mut images, 80);
        for dirty in [false, true] {
            let start = std::time::Instant::now();
            for _ in 0..100 {
                if dirty {
                    app.apply(Update::ToolPatched {
                        id: "animated-99".into(),
                        title: None,
                        kind: None,
                        status: None,
                        script: None,
                        output: Some(vec!["more output".into()]),
                        images: None,
                        append_output: true,
                        intent: None,
                        backgrounded: false,
                    });
                }
                refresh_transcript_cache_with_images(&mut app, &mut images, 80);
            }
            eprintln!(
                "100 running cards, 100 draws, visible_content_dirty={dirty}: {:?}",
                start.elapsed()
            );
        }
    }

    #[test]
    fn dynamic_cards_refresh_on_first_draw_scroll_and_follow_after_replacement() {
        let mut app = App::new(
            PathBuf::from("/tmp/kit"),
            "test".into(),
            "test".into(),
            "0:0".into(),
        );
        for (id, title) in [("owner", "compose"), ("child", "shell")] {
            app.apply(Update::ToolStarted {
                id: id.into(),
                title: title.into(),
                kind: ToolKind::Other,
                script: Some("return 1".into()),
                backgrounded: false,
            });
        }
        app.apply(Update::ToolParent {
            id: "child".into(),
            parent: Some("owner".into()),
        });
        for block in &mut app.blocks {
            if let Block::Tool(call) = block {
                call.started = Some(std::time::Instant::now() - Duration::from_secs(100));
            }
        }
        app.apply(Update::AgentMessage {
            id: "long".into(),
            text: "history\n".repeat(100),
            append: false,
        });
        let _ = render(&mut app, 40, 16);
        assert!(app.transcript_cache[1].as_ref().unwrap().rows.is_empty());
        app.apply(Update::ToolPatched {
            id: "child".into(),
            title: None,
            kind: None,
            status: None,
            script: None,
            output: Some(vec!["updated while offscreen".into()]),
            images: None,
            append_output: true,
            intent: None,
            backgrounded: false,
        });
        let _ = render(&mut app, 40, 16);
        // Scroll to the owner through the same draw path used by the terminal.
        app.follow = false;
        app.scroll = 0;
        let screen = render(&mut app, 40, 16);
        assert!(screen.contains("Running tools"), "{screen}");
        app.apply(Update::ToolPatched {
            id: "owner".into(),
            title: Some("Updated owner".into()),
            kind: None,
            status: None,
            script: None,
            output: None,
            images: None,
            append_output: false,
            intent: None,
            backgrounded: false,
        });
        let screen = render(&mut app, 40, 16);
        assert!(screen.contains("Updated owner"), "{screen}");
        assert_transcript_rows_equal(
            &app.transcript_cache[0].as_ref().unwrap().rows,
            &super::transcript_block_rows(&app, 0, app.transcript_cache_width, false).0,
        );
        app.follow = true;
        app.apply(Update::AgentMessage {
            id: "long".into(),
            text: "short".into(),
            append: false,
        });
        let screen = render(&mut app, 40, 16);
        assert!(screen.contains("short"), "{screen}");
        assert_transcript_rows_equal(
            &app.transcript_cache[0].as_ref().unwrap().rows,
            &super::transcript_block_rows(&app, 0, app.transcript_cache_width, false).0,
        );
        assert!(app.transcript_cache[1].as_ref().unwrap().rows.is_empty());
    }

    #[test]
    fn running_thought_width_and_elapsed_reflow_matches_full_layout() {
        let mut app = App::new(
            PathBuf::from("/tmp/kit"),
            "test".into(),
            "test".into(),
            "0:0".into(),
        );
        app.apply(Update::AgentThought {
            id: "thought".into(),
            text: "reasoning text".into(),
            append: true,
        });
        for width in [40, 18, 40] {
            if let Block::Thought { started, .. } = &mut app.blocks[0] {
                *started = Some(std::time::Instant::now() - Duration::from_secs(100));
            }
            let _ = render(&mut app, width, 16);
            assert_transcript_rows_equal(
                &app.transcript_cache[0].as_ref().unwrap().rows,
                &super::transcript_block_rows(&app, 0, app.transcript_cache_width, false).0,
            );
            assert_eq!(
                app.transcript_prefixes.last().copied(),
                Some(app.transcript_cache[0].as_ref().unwrap().rows.len())
            );
        }
    }

    #[test]
    fn streamed_layout_matches_full_renderer_across_structural_suffixes() {
        for reserve_images in [false, true] {
            for suffix in [
                "more plain text\nlast line",
                "# Heading\n- **bold item**\n1. Ordered item\n> quoted text\nend",
                "| column | value |\n| --- | --- |\n| a | longer value |",
                "```rust\nlet x = 1;\n```\nafter",
                "~~~\nunfinished code\nmore",
                "[linked words](https://example.com) ![plot](plot.png) end",
                "![multiline\nalt](plot.png) after\nmore",
                "[multiline\nlink](https://example.com) after",
                "**bold** and `inline`\nnext",
                "Example: `syntax\n![plot](plot.png)`\nafter",
                "```rust\nlet x = 1;\n```extra\n```\nafter",
                "```rust\n![not_an_image](plot.png)\n```\n![real](real.png)\n",
            ] {
                let mut app = App::new(
                    PathBuf::from("/tmp/kit"),
                    "test".into(),
                    "test".into(),
                    "0:0".into(),
                );
                let mut images = if reserve_images {
                    ImageRuntime::with_picker(Picker::halfblocks())
                } else {
                    ImageRuntime::disabled()
                };
                let source = format!("Stable prose with unicode café.\nAnother line.\n{suffix}");
                for ch in source.chars() {
                    app.apply(Update::AgentMessage {
                        id: "stream".into(),
                        text: ch.to_string(),
                        append: true,
                    });
                    refresh_transcript_cache_with_images(&mut app, &mut images, 19);
                    let (expected, placements) =
                        super::transcript_block_rows(&app, 0, 19, reserve_images);
                    let cached = app.transcript_cache[0].as_ref().unwrap();
                    assert_cached_block_rows_equal(cached, &expected);
                    assert_eq!(
                        cached
                            .images
                            .iter()
                            .map(|p| (p.row, &p.destination))
                            .collect::<Vec<_>>(),
                        placements
                            .iter()
                            .map(|p| (p.row, &p.destination))
                            .collect::<Vec<_>>()
                    );
                }
                // Both resizing and replacement must discard incompatible prefixes.
                for (text, width) in [(source.as_str(), 9), ("Replacement\n```\ncode", 9)] {
                    app.apply(Update::AgentMessage {
                        id: "stream".into(),
                        text: text.into(),
                        append: false,
                    });
                    refresh_transcript_cache_with_images(&mut app, &mut images, width);
                    assert_cached_block_rows_equal(
                        app.transcript_cache[0].as_ref().unwrap(),
                        &super::transcript_block_rows(&app, 0, width, reserve_images).0,
                    );
                }
            }
        }
    }

    #[test]
    fn streamed_closed_fences_carry_syntax_budget_across_frozen_prefix() {
        let mut app = App::new(
            PathBuf::from("/tmp/kit"),
            "test".into(),
            "test".into(),
            "0:0".into(),
        );
        let mut images = ImageRuntime::disabled();
        // Two closed Rust fences whose combined body exceeds the 128 KiB syntax budget.
        let body_line = "let value: usize = 42; // padding comment for syntax budget\n";
        let big_body = body_line.repeat(2400);
        let first_fence = format!("```rust\n{big_body}```\n");
        let second_fence = "```rust\nfn after_budget() -> usize { 1 }\n```\n";
        for chunk in [first_fence.as_str(), second_fence] {
            app.apply(Update::AgentMessage {
                id: "budget".into(),
                text: chunk.into(),
                append: true,
            });
            refresh_transcript_cache_with_images(&mut app, &mut images, 80);
        }
        let cached = app.transcript_cache[0].as_ref().unwrap();
        let (expected, _) = super::transcript_block_rows(&app, 0, 80, false);
        assert_transcript_rows_equal(&cached.rows, &expected);
    }

    #[test]
    fn structured_assistant_images_share_viewports_with_markdown_images() {
        let parts = vec![
            super::AgentPart::Text("before".into()),
            super::AgentPart::Image(UserImage::new("AQID".into(), "image/png".into(), 0).unwrap()),
            super::AgentPart::Text("after ![markdown](chart.png) end".into()),
        ];
        let (rows, placements) = super::agent_parts_rows(&parts, 0, 120, true);
        assert_eq!(placements.len(), 2);
        assert_eq!(placements[0].source, 1);
        assert!(placements[0].destination.is_none());
        assert_eq!(placements[1].destination.as_deref(), Some("chart.png"));
        assert!(line_text(&rows[0].0).contains("before"));
        assert!(line_text(&rows[placements[1].row - 1].0).contains("after"));
        assert!(!line_text(&rows[placements[1].row - 1].0).contains("end"));
        assert_eq!(
            line_text(&rows[placements[1].row + super::RESERVED_ROWS as usize].0),
            " end"
        );
        assert!(super::agent_parts_rows(&parts, 0, 120, false).1.is_empty());
    }

    #[test]
    fn assistant_inline_images_preserve_text_rows_and_emphasis() {
        for source in [
            "before ![alt](image.png) after",
            "**before ![alt](image.png) after**",
        ] {
            for width in [12, 120] {
                let mut expected = Vec::new();
                super::append_agent_rows(&mut expected, source, 0, 0, width);
                let (plain, disabled) = super::agent_block_rows(source, 0, width, false);
                assert!(disabled.is_empty());
                assert_eq!(plain.len(), expected.len());
                let (images, placements) = super::agent_block_rows(source, 0, width, true);
                assert_eq!(placements.len(), 1);
                let preview = placements[0].row;
                let after = preview + super::RESERVED_ROWS as usize;
                assert!(line_text(&images[preview - 1].0).ends_with(")"));
                assert_eq!(
                    images[..preview]
                        .iter()
                        .map(|row| line_text(&row.0))
                        .collect::<String>()
                        .split_whitespace()
                        .collect::<String>(),
                    "before![alt](image.png)"
                );
                assert_eq!(line_text(&images[after].0).trim(), "after");
                assert!(
                    !images[..preview]
                        .iter()
                        .any(|row| line_text(&row.0).contains("after"))
                );
                for (expected, plain) in expected.iter().zip(&plain) {
                    assert_eq!(plain.0, expected.0);
                }
                if source.starts_with("**") {
                    for row in images[..preview].iter().chain(&images[after..]) {
                        assert!(
                            row.0
                                .spans
                                .iter()
                                .filter(|span| !span.content.trim().is_empty())
                                .all(|span| {
                                    span.style.add_modifier.contains(super::Modifier::BOLD)
                                })
                        );
                    }
                }
                if width == 120 {
                    assert_eq!(plain.len(), 1);
                    assert_eq!(line_text(&plain[0].0), "before ![alt](image.png) after");
                    if source.starts_with("**") {
                        assert!(plain[0].0.spans.iter().all(|span| {
                            span.style.add_modifier.contains(super::Modifier::BOLD)
                        }));
                    }
                }
            }
        }
    }

    #[test]
    fn assistant_image_viewports_follow_layout_units() {
        for source in [
            "# Heading\n**before ![alt](a.png)**\nnext ![other](b.png)\n```rust\nlet x = 1;\n```",
            "| A | B |\n| --- | --- |\n| ![alt](a.png) | **after** |\nnext ![other](b.png)",
        ] {
            for width in [18, 120] {
                let (plain, _) = super::agent_block_rows(source, 3, width, false);
                let (images, placements) = super::agent_block_rows(source, 3, width, true);
                assert_eq!(placements.len(), 2);
                assert_eq!(placements[0].destination.as_deref(), Some("a.png"));
                assert_eq!(placements[1].destination.as_deref(), Some("b.png"));
                let text_rows: Vec<_> = images
                    .iter()
                    .enumerate()
                    .filter(|(row, _)| {
                        !placements.iter().any(|image| {
                            (image.row..image.row + super::RESERVED_ROWS as usize).contains(row)
                        })
                    })
                    .map(|(_, row)| row)
                    .collect();
                assert_eq!(text_rows.len(), plain.len());
                for (actual, expected) in text_rows.iter().zip(&plain) {
                    assert_eq!(actual.0, expected.0);
                    assert_eq!(
                        actual.1.1.as_ref().map(|hit| &hit.range),
                        expected.1.1.as_ref().map(|hit| &hit.range)
                    );
                }
            }
        }
    }

    #[test]
    fn assistant_markdown_images_keep_prose_order_and_code_literal() {
        let source =
            "before ![first](a.png) between ![second](https://example.invalid/b.png) after";
        let (rows, placements) = super::agent_block_rows(source, 0, 120, true);
        assert_eq!(placements.len(), 2);
        assert_eq!(placements[0].destination.as_deref(), Some("a.png"));
        assert_eq!(
            placements[1].destination.as_deref(),
            Some("https://example.invalid/b.png")
        );
        assert!(line_text(&rows[placements[0].row - 1].0).contains("before"));
        assert!(!line_text(&rows[placements[0].row - 1].0).contains("between"));
        assert!(line_text(&rows[placements[1].row - 1].0).contains("between"));
        assert!(!line_text(&rows[placements[1].row - 1].0).contains("after"));
        assert_eq!(
            line_text(&rows[placements[1].row + super::RESERVED_ROWS as usize].0),
            " after"
        );
        assert!(placements[1].row >= placements[0].row + super::RESERVED_ROWS as usize);
        let (_, disabled) = super::agent_block_rows(source, 0, 120, false);
        assert!(disabled.is_empty());
        for source in [
            "`![literal](a.png)`",
            "```md\n![literal](a.png)\n```",
            "![incomplete](a.png",
        ] {
            assert!(super::agent_block_rows(source, 0, 120, true).1.is_empty());
        }
    }

    fn assert_same_line_image_order(width: usize) {
        let source =
            "**before ![first](a.png) between ![second](b.png) after**\n```rust\nlet x = 1;\n```";
        let (rows, images) = super::agent_block_rows(source, 3, width, true);
        assert_eq!(images.len(), 2);
        let end_first = images[0].row + super::RESERVED_ROWS as usize;
        let end_second = images[1].row + super::RESERVED_ROWS as usize;
        let text = |range: std::ops::Range<usize>| {
            rows[range]
                .iter()
                .map(|row| line_text(&row.0))
                .collect::<String>()
                .split_whitespace()
                .collect::<String>()
        };
        assert_eq!(text(0..images[0].row), "before![first](a.png)");
        assert_eq!(text(end_first..images[1].row), "between![second](b.png)");
        assert_eq!(line_text(&rows[end_second].0), " after");
        for row in rows[..images[0].row]
            .iter()
            .chain(&rows[end_first..images[1].row])
            .chain(&rows[end_second..end_second + 1])
        {
            assert!(
                row.0
                    .spans
                    .iter()
                    .filter(|span| !span.content.trim().is_empty())
                    .all(|span| span.style.add_modifier.contains(super::Modifier::BOLD))
            );
        }
        let (plain, _) = super::agent_block_rows(source, 3, width, false);
        let code_rows = |rows: Vec<super::CachedTranscriptRow>| {
            rows.into_iter()
                .filter_map(|row| row.1.1.map(|hit| (row.0, hit.block, hit.range)))
                .collect::<Vec<_>>()
        };
        let actual = code_rows(rows);
        assert!(!actual.is_empty());
        assert!(
            actual
                .iter()
                .all(|(_, block, range)| *block == 3 && &source[range.clone()] == "let x = 1;")
        );
        assert_eq!(actual, code_rows(plain));
    }

    fn assert_image_continuation_gutter(prefix: &str, indent: usize) {
        for two_images in [false, true] {
            let prose = "alpha bravo charlie delta echo foxtrot";
            let tail = if two_images {
                format!("{prose} ![second](b.png) {prose}")
            } else {
                prose.to_string()
            };
            let source = format!("{prefix}![alt](a.png) {tail}");
            let (rows, images) = super::agent_block_rows(&source, 0, 20, true);
            assert_eq!(images.len(), if two_images { 2 } else { 1 });
            for (index, image) in images.iter().enumerate() {
                let start = image.row + super::RESERVED_ROWS as usize;
                let end = images.get(index + 1).map_or(rows.len(), |next| next.row);
                let text: Vec<_> = rows[start..end]
                    .iter()
                    .map(|row| line_text(&row.0))
                    .collect();
                assert!(text.len() > 1);
                for line in &text {
                    assert_eq!(
                        line.len() - line.trim_start().len(),
                        indent,
                        "{source}: {line:?}"
                    );
                    assert!(unicode_width::UnicodeWidthStr::width(line.as_str()) <= 20);
                }
                let actual = text
                    .iter()
                    .map(|line| line.trim())
                    .collect::<Vec<_>>()
                    .join(" ");
                let expected = if index + 1 < images.len() {
                    format!("{prose} ![second](b.png)")
                } else {
                    prose.to_string()
                };
                assert_eq!(actual, expected, "{source}");
                // Words fit this width: the gutter must not make prose atomic
                // and force character wrapping or half-width indentation.
                assert_eq!(text[0], format!("{}alpha bravo", " ".repeat(indent)));
            }
        }
    }

    #[test]
    fn assistant_list_images_preserve_wrapped_continuation_gutter() {
        assert_image_continuation_gutter("- ", 2);
        assert_image_continuation_gutter("  - ", 4);
    }

    #[test]
    fn assistant_quote_images_preserve_wrapped_continuation_gutter() {
        assert_image_continuation_gutter("> ", 2);
        assert_image_continuation_gutter("  > ", 4);
    }

    #[test]
    fn assistant_same_line_images_order_wide() {
        assert_same_line_image_order(120);
    }

    #[test]
    fn assistant_same_line_images_order_wrapped() {
        assert_same_line_image_order(12);
    }

    #[test]
    fn agent_rows_render_three_lines_ancestry_duration_and_palette() {
        let top = test_agent(
            "Scout",
            SubagentStatus::Working,
            None,
            None,
            "Trace ACP lifecycle",
        );
        let lines = agent_lines(&tree_row(&top, vec![], false, false), false, 0, 74_000, 48);
        assert!(
            line_text(&lines[0]).starts_with("⠋ Scout"),
            "{}",
            line_text(&lines[0])
        );
        assert!(
            line_text(&lines[0]).ends_with("test  g1"),
            "{}",
            line_text(&lines[0])
        );
        let second = line_text(&lines[1]);
        assert_eq!(second, "  Trace ACP lifecycle");
        assert_eq!(line_text(&lines[2]), "  1m 12s");
        assert_eq!(
            lines[0].spans[1].style.fg,
            Some(ratatui::style::Color::Cyan)
        );

        let nested = test_agent(
            "Scout",
            SubagentStatus::Starting,
            None,
            Some("Pip"),
            "Trace ACP lifecycle",
        );
        let lines = agent_lines(
            &tree_row(&nested, vec![true], false, false),
            false,
            0,
            74_000,
            48,
        );
        assert!(
            line_text(&lines[0]).starts_with("│  └─ ⠁ Scout "),
            "{}",
            line_text(&lines[0])
        );
        assert!(line_text(&lines[1]).starts_with("│     Trace ACP lifecycle"));

        let lines = agent_lines(
            &tree_row(&nested, vec![false], true, false),
            false,
            0,
            74_000,
            48,
        );
        assert!(
            line_text(&lines[0]).starts_with("   ├─ ⠁ Scout "),
            "{}",
            line_text(&lines[0])
        );
        assert!(line_text(&lines[1]).starts_with("   │  Trace ACP lifecycle"));

        let lines = agent_lines(&tree_row(&nested, vec![], true, true), false, 0, 74_000, 48);
        assert!(
            line_text(&lines[0]).starts_with("⠁ Scout · via Pip "),
            "{}",
            line_text(&lines[0])
        );
        assert!(line_text(&lines[1]).starts_with("│ Trace ACP lifecycle"));
        assert_eq!(
            lines[0].spans[1].style.fg,
            Some(ratatui::style::Color::Yellow)
        );

        let idle = test_agent("Scout", SubagentStatus::Idle, None, None, "done");
        let idle_lines = agent_lines(&tree_row(&idle, vec![], false, false), false, 0, 74_000, 20);
        assert!(
            line_text(&idle_lines[0]).starts_with("○ Scout "),
            "{}",
            line_text(&idle_lines[0])
        );
        assert!(
            idle_lines[0].spans[1]
                .style
                .add_modifier
                .contains(ratatui::style::Modifier::DIM)
        );
        let mut failed = test_agent(
            "Scout",
            SubagentStatus::Idle,
            Some(GenerationOutcome::Failed),
            None,
            "failed",
        );
        failed.generation_finished_at_unix_ms = Some(72_000);
        let failed_lines = agent_lines(
            &tree_row(&failed, vec![], false, false),
            false,
            0,
            74_000,
            20,
        );
        assert!(
            line_text(&failed_lines[0]).starts_with("✗ Scout "),
            "{}",
            line_text(&failed_lines[0])
        );
        assert_eq!(
            failed_lines[0].spans[1].style.fg,
            Some(ratatui::style::Color::Red)
        );
        assert!(
            line_text(
                &agent_lines(
                    &tree_row(&failed, vec![], false, false),
                    false,
                    0,
                    77_000,
                    20,
                )[0]
            )
            .starts_with("○ Scout ")
        );
    }

    #[test]
    fn truncate_to_width_preserves_extended_grapheme_clusters() {
        for (text, width, expected) in [
            ("❤️x", 2, "…"),
            ("❤️xx", 3, "❤️…"),
            ("🇺🇸xx", 3, "🇺🇸…"),
            ("e\u{301}xx", 2, "e\u{301}…"),
            ("👩‍💻xx", 3, "👩‍💻…"),
        ] {
            assert_eq!(truncate_to_width(text, width), expected);
            assert!(UnicodeWidthStr::width(expected) <= width);
        }
    }

    #[test]
    fn agent_rows_show_usage_below_excerpt() {
        let mut row = test_agent(
            "Scout",
            SubagentStatus::Working,
            None,
            None,
            "Trace ACP lifecycle",
        );
        row.usage = Some(super::super::app::ContextUsage {
            used: 41_200,
            size: 200_000,
        });
        let lines = agent_lines(&tree_row(&row, vec![], false, false), false, 0, 74_000, 48);
        let second = line_text(&lines[1]);
        assert_eq!(second, "  Trace ACP lifecycle");
        assert_eq!(line_text(&lines[2]), "  ▰▱▱▱▱▱ 41k · 1m 12s");

        let lines = agent_lines(&tree_row(&row, vec![], false, false), false, 0, 74_000, 30);
        assert_eq!(line_text(&lines[1]), "  Trace ACP lifecycle");
        assert_eq!(line_text(&lines[2]), "  ▰▱▱▱▱▱ 41k · 1m 12s");
    }

    #[test]
    fn agent_rows_mark_the_harness_vendor_only_when_asked() {
        let mut row = test_agent(
            "Designer",
            SubagentStatus::Idle,
            None,
            None,
            "Propose a palette",
        );
        row.vendor = kit_core::events::HarnessVendor::Claude;
        let plain = agent_lines(&tree_row(&row, vec![], false, false), false, 0, 74_000, 48);
        assert!(
            line_text(&plain[0]).starts_with("○ Designer "),
            "{}",
            line_text(&plain[0])
        );
        assert_eq!(line_text(&plain[1]), "  idle · resumable");
        let marked = agent_lines(&tree_row(&row, vec![], false, false), true, 0, 74_000, 48);
        assert!(
            line_text(&marked[0]).starts_with("○ ✱ Designer "),
            "{}",
            line_text(&marked[0])
        );
        assert_eq!(
            marked[0].spans[2].style,
            super::theme::vendor_mark(kit_core::events::HarnessVendor::Claude).1
        );
    }

    #[test]
    fn agents_panel_marks_vendors_only_for_mixed_rosters() {
        let mut app = panel_app(1);
        let mut terminal = Terminal::new(TestBackend::new(46, 9)).expect("terminal");
        terminal
            .draw(|frame| draw_agents(frame, &mut app, frame.area()))
            .expect("draw succeeds");
        assert_eq!(
            buffer_cells(terminal.backend().buffer(), 1, 1..10),
            "○ Scout 0"
        );

        app.apply(Update::Runtime(RuntimeEvent::SubagentStateChanged {
            id: "codex".into(),
            name: "Fixer".into(),
            status: SubagentStatus::Working,
            outcome: None,
            generation: 1,
            task: "Patch the parser".into(),
            parent_id: None,
            parent_name: None,
            harness: "acp.codex".into(),
            vendor: kit_core::events::HarnessVendor::Codex,
            model: None,
            created_at_unix_ms: 3_000,
            generation_started_at_unix_ms: 3_000,
            generation_finished_at_unix_ms: None,
        }));
        terminal
            .draw(|frame| draw_agents(frame, &mut app, frame.area()))
            .expect("draw succeeds");
        let buffer = terminal.backend().buffer();
        assert_eq!(buffer_cells(buffer, 1, 1..10), "⠋ ◎ Fixer");
        assert_eq!(buffer_cells(buffer, 4, 1..12), "○ k Scout 0");
    }

    #[test]
    fn agents_panel_fits_nested_long_identity_and_preserves_generation() {
        let mut app = panel_app(1);
        app.apply(Update::Runtime(RuntimeEvent::SubagentStateChanged {
            id: "child".into(),
            name: "Nested agent with a long name".into(),
            status: SubagentStatus::Working,
            outcome: None,
            generation: 123,
            task: "Patch the parser".into(),
            parent_id: Some("agent-0".into()),
            parent_name: Some("Scout 0".into()),
            harness: "acp.codex".into(),
            vendor: kit_core::events::HarnessVendor::Codex,
            model: Some("very-long-model-模型-identifier-that-exceeds-panel-width".into()),
            created_at_unix_ms: 3_000,
            generation_started_at_unix_ms: 3_000,
            generation_finished_at_unix_ms: None,
        }));
        for width in [30, 46, 60] {
            let mut terminal = Terminal::new(TestBackend::new(width, 12)).expect("terminal");
            terminal
                .draw(|frame| draw_agents(frame, &mut app, frame.area()))
                .expect("draw succeeds");
            let row = buffer_row(terminal.backend().buffer(), 4);
            assert!(row.contains("└─ ⠋ ◎ Nes"), "{row}");
            assert!(row.contains("…"), "{row}");
            assert!(row.ends_with("g123│"), "{row}");
        }
    }

    #[test]
    fn agent_rows_truncate_unicode_excerpt_independently_of_usage() {
        let row = test_agent(
            "Scout",
            SubagentStatus::Working,
            None,
            None,
            "🦀🦀 lifecycle work",
        );
        let lines = agent_lines(&tree_row(&row, vec![], false, false), false, 0, 3_500, 12);
        assert_eq!(line_text(&lines[1]), "  🦀🦀 life…");
        assert_eq!(line_text(&lines[2]), "  1.5s");
        assert_eq!(
            unicode_width::UnicodeWidthStr::width(line_text(&lines[1]).as_str()),
            12
        );

        let lines = agent_lines(&tree_row(&row, vec![], false, false), false, 0, 3_500, 4);
        assert!(unicode_width::UnicodeWidthStr::width(line_text(&lines[1]).as_str()) <= 4);
    }

    #[test]
    fn agents_layout_obeys_hidden_and_107_108_boundaries() {
        let area_107 = ratatui::layout::Rect::new(2, 3, 107, 20);
        assert_eq!(body_layout(area_107, false, false), (area_107, None));
        assert_eq!(body_layout(area_107, true, true), (area_107, None));
        assert_eq!(body_layout(area_107, true, false), (area_107, None));

        let area_108 = ratatui::layout::Rect::new(2, 3, 108, 20);
        assert_eq!(
            body_layout(area_108, true, false),
            (
                ratatui::layout::Rect::new(2, 3, 62, 20),
                Some(ratatui::layout::Rect::new(64, 3, 46, 20)),
            )
        );
    }

    fn panel_app(agent_count: usize) -> App {
        let mut app = App::new(
            PathBuf::from("/tmp/project"),
            "provider".into(),
            "model".into(),
            "127.0.0.1:7331".into(),
        );
        for index in 0..agent_count {
            app.apply(Update::Runtime(RuntimeEvent::SubagentStateChanged {
                id: format!("agent-{index}"),
                name: format!("Scout {index}"),
                status: SubagentStatus::Idle,
                outcome: Some(GenerationOutcome::Success),
                generation: 1,
                task: format!("Task {index}"),
                parent_id: None,
                parent_name: None,
                harness: "acp.kit".into(),
                vendor: kit_core::events::HarnessVendor::Kit,
                model: Some("test".into()),
                created_at_unix_ms: 1_000 + index as u64,
                generation_started_at_unix_ms: 2_000,
                generation_finished_at_unix_ms: Some(74_000),
            }));
        }
        app
    }

    #[test]
    fn focused_child_media_paste_stays_text_without_changing_root() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("image.png");
        std::fs::write(&path, b"png").unwrap();
        let text = path.to_str().unwrap();
        for can_steer in [true, false] {
            let mut app = panel_app(1);
            app.paste("root draft");
            app.apply(Update::Runtime(RuntimeEvent::SubagentStateChanged {
                id: "agent-0".into(),
                name: "Scout 0".into(),
                status: SubagentStatus::Working,
                outcome: None,
                generation: 2,
                task: "task".into(),
                parent_id: None,
                parent_name: None,
                harness: "acp.kit".into(),
                vendor: kit_core::events::HarnessVendor::Kit,
                model: None,
                created_at_unix_ms: 1,
                generation_started_at_unix_ms: 1,
                generation_finished_at_unix_ms: None,
            }));
            app.apply(Update::Runtime(RuntimeEvent::SubagentCapabilities {
                id: "agent-0".into(),
                generation: 2,
                can_steer,
            }));
            app.focus_child("agent-0".into());

            super::super::handle(&mut app, crossterm::event::Event::Paste(text.into()));

            assert_eq!(app.editor.text(), "root draft");
            assert!(app.attachments.is_empty());
            let child = &app.child_views["agent-0"].app;
            assert_eq!(child.editor.text(), if can_steer { text } else { "" });
            assert!(child.attachments.is_empty());
        }
    }

    #[test]
    fn dragged_scrollbar_thumb_stays_under_the_pointer() {
        use crossterm::event::MouseButton;

        let mut app = App::new(
            PathBuf::from("/tmp/kit"),
            "test".into(),
            "test".into(),
            "0:0".into(),
        );
        let numbers: Vec<String> = (1..=100).map(|n| n.to_string()).collect();
        app.blocks.push(Block::Agent(numbers.join("\n\n")));
        let mut terminal = Terminal::new(TestBackend::new(40, 20)).expect("terminal");
        let mut images = ImageRuntime::disabled();
        let mut thumb = |app: &mut App| {
            terminal
                .draw(|frame| draw(frame, app, &mut images))
                .expect("draw succeeds");
            let bar = app.transcript_bar;
            let buffer = terminal.backend().buffer();
            (bar.y..bar.y + bar.height)
                .filter(|&row| buffer[(bar.x, row)].symbol() == "█")
                .collect::<Vec<u16>>()
        };
        let mouse = |kind, column, row| MouseEvent {
            kind,
            column,
            row,
            modifiers: KeyModifiers::NONE,
        };

        let following = thumb(&mut app);
        let bar = app.transcript_bar;
        assert!(bar.height > 0);
        assert_eq!(following.last(), Some(&(bar.y + bar.height - 1)));

        // Grabbing the thumb's top row leaves it in place and still following.
        app.handle_mouse(mouse(
            MouseEventKind::Down(MouseButton::Left),
            bar.x,
            following[0],
        ));
        assert_eq!(thumb(&mut app), following);
        assert!(app.follow);

        for row in [bar.y + 2, bar.y + 5, bar.y] {
            app.handle_mouse(mouse(MouseEventKind::Drag(MouseButton::Left), bar.x, row));
            assert_eq!(thumb(&mut app).first(), Some(&row));
        }
        assert_eq!(app.scroll, 0);
        assert!(app.selection.is_none());
    }

    #[test]
    fn focused_child_frame_emits_visible_link_destinations() {
        let mut app = panel_app(1);
        app.blocks
            .push(Block::Agent("[root link](https://example.com/root)".into()));
        app.phase = Phase::Working;
        let capture = Capture::default();
        let mut terminal = Terminal::with_options(
            HyperlinkBackend::new(capture.clone()),
            ratatui::TerminalOptions {
                viewport: ratatui::Viewport::Fixed(ratatui::layout::Rect::new(0, 0, 80, 24)),
            },
        )
        .unwrap();
        let mut images = ImageRuntime::disabled();
        super::super::draw_frame(&mut terminal, &mut app, &mut images).unwrap();
        let output = String::from_utf8(capture.bytes()).unwrap();
        assert!(output.contains("https://example.com/root\x1b\\"));
        capture.clear();

        // Hidden root controls must not suppress the child's native links.
        app.paste("/");
        assert!(native_links_obscured(&app));
        app.focus_child("agent-0".into());
        // A retained slash draft has root-style completions, but the child
        // renders no completion popup, even when the draft is read-only.
        let child = &mut app.child_views.get_mut("agent-0").unwrap().app;
        child.editor.insert_str("/model");
        assert!(native_links_obscured(child));
        app.child_views
            .get_mut("agent-0")
            .unwrap()
            .app
            .blocks
            .push(Block::Agent(
                "[child link](https://example.com/child)".into(),
            ));
        super::super::draw_frame(&mut terminal, &mut app, &mut images).unwrap();
        let output = String::from_utf8(capture.bytes()).unwrap();
        assert!(output.contains("https://example.com/child\x1b\\"));
        assert!(!output.contains("https://example.com/root\x1b\\"));
    }

    fn buffer_row(buffer: &ratatui::buffer::Buffer, row: u16) -> String {
        (0..buffer.area.width)
            .map(|column| buffer[(column, row)].symbol())
            .collect()
    }

    fn buffer_cells(
        buffer: &ratatui::buffer::Buffer,
        row: u16,
        columns: std::ops::Range<u16>,
    ) -> String {
        columns
            .map(|column| buffer[(column, row)].symbol())
            .collect()
    }

    fn wait_for_image_decode(images: &mut ImageRuntime) {
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while images.pending() && std::time::Instant::now() < deadline {
            images.poll();
            std::thread::sleep(Duration::from_millis(2));
        }
        images.poll();
        assert!(!images.pending(), "background image decode did not finish");
    }

    fn buffer_contains_black_image_cell(buffer: &ratatui::buffer::Buffer) -> bool {
        (0..buffer.area.height).any(|row| {
            (0..buffer.area.width).any(|column| {
                let cell = &buffer[(column, row)];
                cell.fg == ratatui::style::Color::Rgb(0, 0, 0)
                    && cell.bg == ratatui::style::Color::Rgb(0, 0, 0)
            })
        })
    }

    #[test]
    fn focused_child_drag_copy_routes_through_root_without_editing_drafts() {
        use crossterm::event::{
            KeyCode, KeyEvent, KeyEventKind, KeyModifiers, MouseButton, MouseEvent, MouseEventKind,
        };

        for mode in ["steerable", "read-only", "pending", "roster"] {
            let mut app = panel_app(1);
            app.editor.insert_str("root draft");
            app.blocks
                .push(Block::Agent("root response must not be copied".into()));
            app.apply(Update::Runtime(RuntimeEvent::SubagentStateChanged {
                id: "agent-0".into(),
                name: "Scout 0".into(),
                status: SubagentStatus::Working,
                outcome: None,
                generation: 2,
                task: "task".into(),
                parent_id: None,
                parent_name: None,
                harness: "acp.kit".into(),
                vendor: kit_core::events::HarnessVendor::Kit,
                model: None,
                created_at_unix_ms: 1,
                generation_started_at_unix_ms: 1,
                generation_finished_at_unix_ms: None,
            }));
            app.focus_child("agent-0".into());
            let child = app.child_views.get_mut("agent-0").unwrap();
            child.can_steer = mode != "read-only";
            child.app.phase = Phase::Working;
            child.app.editor.insert_str("child draft");
            child
                .app
                .blocks
                .push(Block::Agent("visible child text".into()));
            if mode == "pending" {
                assert!(
                    matches!(app.handle_key(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE)), Action::SteerChild { text, .. } if text == "child draft")
                );
            }
            app.agents_keyboard_focus = mode == "roster";
            let frame = render(&mut app, 100, 24);
            let row = frame
                .lines()
                .position(|line| line.contains("visible child text"))
                .expect("child transcript is visible") as u16;
            let left = app.child_views["agent-0"].app.transcript_left as u16;
            let mouse = |kind, column| MouseEvent {
                kind,
                column,
                row,
                modifiers: KeyModifiers::NONE,
            };
            app.handle_mouse(mouse(MouseEventKind::Down(MouseButton::Left), left));
            app.handle_mouse(mouse(MouseEventKind::Drag(MouseButton::Left), left + 6));
            assert!(matches!(
                app.handle_mouse(mouse(MouseEventKind::Up(MouseButton::Left), left + 6)),
                Action::None
            ));
            assert_eq!(
                app.child_views["agent-0"].app.selection_text().as_deref(),
                Some("visible")
            );
            let frame = render(&mut app, 100, 24);
            assert!(frame.lines().last().unwrap().contains("^y copy selection"));

            let mut release = KeyEvent::new(KeyCode::Char('c'), KeyModifiers::SUPER);
            release.kind = KeyEventKind::Release;
            assert!(matches!(app.handle_key(release), Action::None));
            assert!(!app.command_copy_observed);
            for (code, modifiers) in [('y', KeyModifiers::CONTROL), ('c', KeyModifiers::SUPER)] {
                assert!(
                    matches!(app.handle_key(KeyEvent::new(KeyCode::Char(code), modifiers)), Action::Copy(text) if text == "visible")
                );
            }
            let frame = render(&mut app, 100, 24);
            assert!(frame.lines().last().unwrap().contains("⌘c copy selection"));
            assert!(!frame.contains("^y copy selection"));

            app.handle_mouse(mouse(MouseEventKind::Down(MouseButton::Left), left));
            for (code, modifiers) in [('c', KeyModifiers::SUPER), ('y', KeyModifiers::CONTROL)] {
                assert!(matches!(
                    app.handle_key(KeyEvent::new(KeyCode::Char(code), modifiers)),
                    Action::None
                ));
            }
            assert!(!render(&mut app, 100, 24).contains("copy selection"));
            assert_eq!(app.editor.text(), "root draft");
            let child = &app.child_views["agent-0"];
            assert_eq!(child.app.editor.text(), "child draft");
            if mode == "pending" {
                assert!(matches!(
                    app.handle_key(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE)),
                    Action::Redraw
                ));
            }
        }
    }

    #[test]
    fn retry_notices_wrap_in_root_and_focused_child_outside_status() {
        for focus in [false, true] {
            let mut app = panel_app(1);
            let target = if focus {
                app.focus_child("agent-0".into());
                let view = app.child_views.get_mut("agent-0").unwrap();
                view.notice = "Child capability notice".into();
                &mut *view.app
            } else {
                app.session_presentation = crate::app::SessionPresentation::Conversation;
                app.toast("local feedback");
                &mut app
            };
            target.phase = Phase::Working;
            target.apply(Update::Notice("Retrying ChatGPT in 250 ms — Attempt 2: Connection failed. Total retry delay: 125 ms.".into()));
            let mut terminal = Terminal::new(TestBackend::new(80, 25)).unwrap();
            let mut images = ImageRuntime::disabled();
            terminal
                .draw(|frame| draw(frame, &mut app, &mut images))
                .unwrap();
            let buffer = terminal.backend().buffer();
            let text = (0..25)
                .map(|row| buffer_row(buffer, row))
                .collect::<Vec<_>>()
                .join(" ");
            let visible = text.split_whitespace().collect::<Vec<_>>().join(" ");
            assert!(visible.contains("Retrying ChatGPT in 250 ms"), "{visible}");
            assert!(visible.contains("Total retry delay: 125 ms."), "{visible}");
            assert!(visible.contains(if focus {
                "Child capability notice"
            } else {
                "local feedback"
            }));
        }
    }

    #[test]
    fn focused_child_draw_uses_child_composer_and_root_roster() {
        for width in [60, 120] {
            let mut app = panel_app(2);
            app.editor.insert_str("ROOT DRAFT MUST STAY HIDDEN");
            app.focus_child("agent-0".into());
            let child = app.child_views.get_mut("agent-0").expect("child view");
            child.app.phase = Phase::Working;
            child.can_steer = true;
            child.app.editor.insert_str("child steering draft");
            child.notice = "Child capability notice".into();
            let mut terminal = Terminal::new(TestBackend::new(width, 25)).expect("terminal");
            let mut images = ImageRuntime::disabled();
            terminal
                .draw(|frame| draw(frame, &mut app, &mut images))
                .expect("draw succeeds");
            let buffer = terminal.backend().buffer();
            let text = (0..25)
                .map(|row| buffer_row(buffer, row))
                .collect::<Vec<_>>()
                .join("\n");
            assert!(text.contains("Back to main (Esc)"));
            assert!(text.contains("Child capability notice"));
            assert!(text.contains("child steering draft"));
            assert!(text.contains("text steer · Enter send"));
            assert!(text.contains("Scout 0"));
            assert!(text.contains("2 agents"));
            assert!(!text.contains("ROOT DRAFT"));
            assert!(app.child_back_area.height > 0);
            assert!(app.child_views.contains_key("agent-0"));
        }
    }

    #[test]
    fn focused_child_layout_keeps_selectable_root_roster() {
        for width in [40, 107, 108, 160] {
            let area = ratatui::layout::Rect::new(0, 4, width, 20);
            let (transcript, roster) = super::child_body_layout(area);
            assert!(transcript.height > 0);
            assert!(
                roster.height >= 6,
                "one three-line row, borders, and footer"
            );
            assert!(roster.width > 2);
            assert!(!transcript.intersects(roster));
            assert_eq!(roster.bottom(), area.bottom());
            if width >= 108 {
                assert_eq!(roster.width, 46);
            } else {
                assert_eq!(roster.width, width);
            }
        }
    }

    #[test]
    fn agents_panel_highlights_selected_three_line_row() {
        let mut app = panel_app(2);
        app.agents_selected = Some("agent-1".into());
        let mut terminal = Terminal::new(TestBackend::new(80, 9)).expect("terminal");
        terminal
            .draw(|frame| draw_agents(frame, &mut app, frame.area()))
            .expect("draw succeeds");
        let buffer = terminal.backend().buffer();
        for row in 4..7 {
            assert!(
                buffer[(1, row)]
                    .modifier
                    .contains(ratatui::style::Modifier::REVERSED)
            );
        }
        assert!(
            !buffer[(1, 1)]
                .modifier
                .contains(ratatui::style::Modifier::REVERSED)
        );
    }

    #[test]
    fn agents_panel_shows_accumulated_reported_cost_by_currency() {
        let mut app = panel_app(3);
        for (id, amount, currency) in [
            ("agent-0", 1.25, "USD"),
            ("agent-0", 1.25, "USD"),
            ("agent-1", 0.5, "USD"),
            ("agent-2", 2.0, "EUR"),
        ] {
            app.apply(Update::Runtime(RuntimeEvent::SubagentUsage {
                id: id.into(),
                used: 1,
                size: 2,
                cost: agent_client_protocol::schema::MaybeUndefined::Value(
                    agent_client_protocol::v2::schema::Cost::new(amount, currency),
                ),
            }));
        }
        let mut terminal = Terminal::new(TestBackend::new(100, 9)).expect("terminal");
        terminal
            .draw(|frame| draw_agents(frame, &mut app, frame.area()))
            .expect("draw succeeds");
        assert!(buffer_row(terminal.backend().buffer(), 7).contains("EUR 2.0000 + $1.7500"));
    }

    #[test]
    fn agents_panel_keeps_footer_fixed_while_overflowing_rows_scroll() {
        let mut app = panel_app(5);
        let mut terminal = Terminal::new(TestBackend::new(46, 9)).expect("terminal");
        terminal
            .draw(|frame| draw_agents(frame, &mut app, frame.area()))
            .expect("draw succeeds");
        let initial = terminal.backend().buffer();
        assert_eq!(buffer_cells(initial, 0, 1..9), " agents ");
        assert_eq!(buffer_cells(initial, 1, 1..10), "○ Scout 0");
        assert_eq!(buffer_cells(initial, 2, 3..19), "idle · resumable");

        assert_eq!(buffer_cells(initial, 4, 1..10), "○ Scout 1");
        assert_eq!(buffer_cells(initial, 7, 1..18), "5 agents · 5 idle");

        app.handle_mouse(MouseEvent {
            kind: MouseEventKind::ScrollDown,
            column: 1,
            row: 1,
            modifiers: KeyModifiers::NONE,
        });
        assert_eq!(app.agents_scroll(), 3);
        terminal
            .draw(|frame| draw_agents(frame, &mut app, frame.area()))
            .expect("draw succeeds");
        let scrolled = terminal.backend().buffer();
        assert_eq!(buffer_cells(scrolled, 1, 1..10), "○ Scout 3");
        assert_eq!(buffer_cells(scrolled, 4, 1..10), "○ Scout 4");
        assert_eq!(buffer_cells(scrolled, 7, 1..18), "5 agents · 5 idle");
        assert_eq!(
            buffer_row(scrolled, 8),
            "╰────────────────────────────────────────────╯"
        );
    }

    #[test]
    fn agents_panel_draws_zero_and_tiny_rectangles_without_panicking() {
        let mut app = panel_app(5);
        app.set_agents_viewport(ratatui::layout::Rect::new(0, 0, 2, 4), 1);
        app.handle_mouse(MouseEvent {
            kind: MouseEventKind::ScrollDown,
            column: 0,
            row: 0,
            modifiers: KeyModifiers::NONE,
        });
        assert_eq!(app.agents_scroll(), 3);

        let mut terminal = Terminal::new(TestBackend::new(1, 1)).expect("terminal");
        terminal
            .draw(|frame| {
                draw_agents(frame, &mut app, ratatui::layout::Rect::default());
                draw_agents(frame, &mut app, ratatui::layout::Rect::new(0, 0, 1, 1));
            })
            .expect("zero and tiny draws succeed");
        assert_eq!(app.agents_scroll(), 3);
    }

    fn model_choice(provider: &str, model: &str) -> crate::app::ModelChoice {
        crate::app::ModelChoice {
            id: format!("{provider}:{model}"),
            provider: provider.into(),
            model: model.into(),
        }
    }

    #[test]
    fn model_viewport_keeps_a_selection_beyond_the_first_page_visible() {
        assert_eq!(model_dialog_viewport(8, 6, 4), 4..8);
        assert_eq!(model_dialog_viewport(8, 1, 4), 0..4);
        assert_eq!(model_dialog_viewport(0, 0, 4), 0..0);
    }

    #[test]
    fn effort_dialog_renders_selection_and_default_toggle() {
        let mut app = sample();
        app.effort_choices = vec![
            EffortChoice {
                id: "default".into(),
                name: "Default".into(),
            },
            EffortChoice {
                id: "high".into(),
                name: "High".into(),
            },
        ];
        app.effort_dialog = Some(EffortDialog {
            selected: 1,
            save_defaults: true,
        });

        let frame = render(&mut app, 60, 12);
        assert!(frame.contains("reasoning effort"), "{frame}");
        assert!(frame.contains("› High"), "{frame}");
        assert!(frame.contains("defaults [x]"), "{frame}");
    }

    #[test]
    fn effort_dialog_keeps_a_long_catalog_selection_visible() {
        let mut app = sample();
        app.effort_choices = (0..10)
            .map(|index| EffortChoice {
                id: format!("level-{index}"),
                name: format!("Level {index}"),
            })
            .collect();
        app.effort_dialog = Some(EffortDialog {
            selected: 9,
            save_defaults: false,
        });
        let frame = render(&mut app, 60, 8);
        assert!(frame.contains("› Level 9"), "{frame}");
    }

    #[test]
    fn model_dialog_renders_the_selected_item_on_a_small_terminal() {
        let mut app = sample();
        app.model_choices = (0..10)
            .map(|index| model_choice("provider", &format!("model-{index}")))
            .collect();
        app.model_dialog = Some(ModelDialog {
            query: String::new(),
            selected: 9,
            save_defaults: false,
            provider: Some("provider".into()),
        });

        let frame = render(&mut app, 24, 8);
        assert!(frame.contains("› model-9"), "{frame}");

        let tiny = render(&mut app, 16, 3);
        assert!(tiny.contains("› model-9"), "{tiny}");
    }

    #[test]
    fn model_dialog_provider_page_lists_only_providers() {
        let mut app = sample();
        app.model_choices = vec![
            model_choice("alpha", "one"),
            model_choice("alpha", "two"),
            model_choice("beta", "three"),
        ];
        app.model_dialog = Some(ModelDialog {
            query: String::new(),
            selected: 1,
            save_defaults: false,
            provider: None,
        });

        let frame = render(&mut app, 60, 12);
        assert!(frame.contains("provider"), "{frame}");
        assert!(frame.contains("  alpha"), "{frame}");
        assert!(frame.contains("› beta"), "{frame}");
        assert!(!frame.contains("three"), "{frame}");
        assert!(frame.contains("esc close"), "{frame}");
        assert!(frame.contains("enter open"), "{frame}");

        app.set_catalog_providers(Some(vec!["alpha".into(), "beta".into()]));
        app.auth_methods = vec![
            agent_client_protocol::v2::schema::AuthMethodTerminal::new("gamma", "Gamma").meta(
                serde_json::Map::from_iter([(
                    kit_core::protocols::acp::AUTH_PROVIDER_META.into(),
                    serde_json::Value::from("gamma"),
                )]),
            ),
        ];
        app.model_dialog.as_mut().unwrap().selected = 2;
        let signed_out = render(&mut app, 60, 12);
        assert!(signed_out.contains("› gamma"), "{signed_out}");
        assert!(signed_out.contains("enter sign in"), "{signed_out}");

        // A signed-in provider whose discovery returned nothing explains the
        // empty page instead of offering a selection.
        app.set_catalog_providers(Some(vec!["alpha".into(), "beta".into(), "delta".into()]));
        app.model_dialog.as_mut().unwrap().provider = Some("delta".into());
        app.model_dialog.as_mut().unwrap().selected = 0;
        let empty = render(&mut app, 70, 12);
        assert!(empty.contains("no models available"), "{empty}");
        assert!(!empty.contains("enter select"), "{empty}");
        app.model_dialog.as_mut().unwrap().query = "zzz".into();
        let unmatched = render(&mut app, 70, 12);
        assert!(unmatched.contains("no matches"), "{unmatched}");
        app.model_dialog.as_mut().unwrap().query.clear();

        app.model_dialog.as_mut().unwrap().provider = Some("alpha".into());
        app.model_dialog.as_mut().unwrap().selected = 0;
        let models = render(&mut app, 60, 12);
        assert!(models.contains("alpha · model"), "{models}");
        assert!(models.contains("› one"), "{models}");
        assert!(!models.contains("three"), "{models}");
        assert!(models.contains("esc back"), "{models}");
    }

    #[test]
    fn file_picker_renders_indexing_empty_and_selected_states() {
        let mut app = sample();
        app.file_picker = Some(FilePickerDialog {
            query_range: 0..1,
            revision: 1,
            activation: 1,
            selected: 0,
            matches: Vec::new(),
            status: FilePickerStatus::Loading,
        });
        let indexing = render(&mut app, 60, 12);
        assert!(indexing.contains("files"), "{indexing}");
        assert!(indexing.contains("indexing workspace files"), "{indexing}");

        app.file_picker.as_mut().unwrap().status = FilePickerStatus::Ready;
        let empty = render(&mut app, 60, 12);
        assert!(empty.contains("no matching files"), "{empty}");

        let dialog = app.file_picker.as_mut().unwrap();
        dialog.matches = (0..10)
            .map(|index| FileMatch {
                relative_path: format!("src/path-{index}.rs"),
                match_byte_offsets: std::iter::once(4..8).collect(),
            })
            .collect();
        dialog.selected = 9;
        let selected = render(&mut app, 24, 8);
        assert!(selected.contains("› src/path-9.rs"), "{selected}");
        let tiny = render(&mut app, 12, 3);
        assert!(tiny.contains("files"), "{tiny}");
    }

    #[test]
    fn file_picker_reports_invalid_query_offsets() {
        for offset in [1, usize::MAX] {
            let mut app = sample();
            app.editor.insert_str("界");
            app.file_picker = Some(FilePickerDialog {
                query_range: offset..offset,
                revision: 1,
                activation: 1,
                selected: 0,
                matches: Vec::new(),
                status: FilePickerStatus::Loading,
            });
            let frame = render(&mut app, 60, 12);
            assert!(frame.contains("invalid file picker position"), "{frame}");
            assert!(!frame.contains("indexing workspace files"), "{frame}");
        }
    }

    #[test]
    fn file_picker_anchors_to_the_at_sign() {
        let mut start = App::new(
            PathBuf::from("/Users/dev/projects/kit"),
            "openai-subscription".into(),
            "gpt-5.4".into(),
            "127.0.0.1:7331".into(),
        );
        start.editor.insert_str("open\n      @app");
        start.file_picker = Some(FilePickerDialog {
            query_range: 11..15,
            revision: 1,
            activation: 1,
            selected: 0,
            matches: vec![FileMatch {
                relative_path: "src/tui/app.rs".into(),
                match_byte_offsets: std::iter::once(8..11).collect(),
            }],
            status: FilePickerStatus::Ready,
        });
        let screen = render(&mut start, 120, 24);
        let lines = screen.lines().collect::<Vec<_>>();
        let prompt_row = lines.iter().position(|line| line.contains('@')).unwrap();
        let prompt_column = lines[prompt_row]
            .chars()
            .position(|cell| cell == '@')
            .unwrap();
        let picker_row = lines
            .iter()
            .position(|line| line.contains(" files "))
            .unwrap();
        let picker_column = lines[picker_row]
            .chars()
            .position(|cell| cell == '╭')
            .unwrap();
        assert_eq!((picker_row, picker_column), (prompt_row + 1, prompt_column));

        let mut active = sample();
        active.editor.insert_str("open\n      @app");
        active.file_picker = start.file_picker;
        let screen = render(&mut active, 120, 24);
        let lines = screen.lines().collect::<Vec<_>>();
        let prompt_row = lines.iter().position(|line| line.contains('@')).unwrap();
        let prompt_column = lines[prompt_row]
            .chars()
            .position(|cell| cell == '@')
            .unwrap();
        let picker_row = (0..prompt_row)
            .rev()
            .find(|row| lines[*row].contains('╰'))
            .unwrap();
        let picker_column = lines[picker_row]
            .chars()
            .position(|cell| cell == '╰')
            .unwrap();
        assert_eq!((picker_row + 1, picker_column), (prompt_row, prompt_column));
    }

    #[test]
    fn file_picker_stays_outside_prompt_when_the_at_sign_scrolls_offscreen() {
        let mut app = App::new(
            PathBuf::from("/Users/dev/projects/kit"),
            "openai-subscription".into(),
            "gpt-5.4".into(),
            "127.0.0.1:7331".into(),
        );
        let input = format!("@{}", "a".repeat(1_000));
        app.editor.insert_str(&input);
        app.file_picker = Some(FilePickerDialog {
            query_range: 0..input.len(),
            revision: 1,
            activation: 1,
            selected: 0,
            matches: vec![FileMatch {
                relative_path: "src/tui/app.rs".into(),
                match_byte_offsets: std::iter::once(8..11).collect(),
            }],
            status: FilePickerStatus::Ready,
        });

        let screen = render(&mut app, 120, 40);
        let lines = screen.lines().collect::<Vec<_>>();
        let last_prompt_row = lines
            .iter()
            .rposition(|line| line.contains("aaaaaaaaaa"))
            .unwrap();
        let picker_row = lines
            .iter()
            .position(|line| line.contains('╭') && line.contains(" files "))
            .unwrap();
        assert!(picker_row > last_prompt_row, "{screen}");
    }

    #[test]
    fn file_picker_stays_visible_near_the_right_edge() {
        let mut app = sample();
        let input = format!("{} @app", "x".repeat(70));
        let query_start = input.find('@').unwrap();
        app.editor.insert_str(&input);
        app.file_picker = Some(FilePickerDialog {
            query_range: query_start..input.len(),
            revision: 1,
            activation: 1,
            selected: 0,
            matches: vec![FileMatch {
                relative_path: "src/tui/app.rs".into(),
                match_byte_offsets: std::iter::once(8..11).collect(),
            }],
            status: FilePickerStatus::Ready,
        });

        let screen = render(&mut app, 80, 24);
        assert!(screen.contains("src/tui/app.rs"), "{screen}");
        let picker_border = screen
            .lines()
            .find(|line| line.contains('╭') && line.contains(" files "))
            .unwrap();
        let left = picker_border.chars().position(|cell| cell == '╭').unwrap();
        let right = picker_border.chars().position(|cell| cell == '╮').unwrap();
        assert_eq!(right - left + 1, 24);
        assert_eq!(right, 79);
    }

    const SCRIPT: &str = "files = shell({ command: \"ls src\" })\n\
        checked = for file in files.lines {\n\
            return shell({ command: \"cargo check\" })\n\
        }\n\
        return checked";

    fn sample() -> App {
        let mut app = App::new(
            PathBuf::from("/Users/dev/projects/kit"),
            "openai-subscription".into(),
            "gpt-5.4".into(),
            "127.0.0.1:7331".into(),
        );
        app.push_user("check every source file".into());
        app.apply(Update::test_text(
            "Reading the tree first.\n\n- one\n- two\n\n```sh\ncargo check\n```".into(),
        ));
        app.apply(Update::ToolStarted {
            id: "call-1".into(),
            title: "compose".into(),
            kind: ToolKind::Other,
            script: Some(SCRIPT.into()),
            backgrounded: false,
        });
        app
    }

    fn render(app: &mut App, width: u16, height: u16) -> String {
        let mut terminal = Terminal::new(TestBackend::new(width, height)).expect("terminal");
        let mut images = crate::image::ImageRuntime::disabled();
        terminal
            .draw(|frame| draw(frame, app, &mut images))
            .expect("draw succeeds");
        let buffer = terminal.backend().buffer().clone();
        (0..buffer.area.height)
            .map(|row| {
                (0..buffer.area.width)
                    .map(|column| buffer[(column, row)].symbol())
                    .collect::<String>()
            })
            .collect::<Vec<_>>()
            .join("\n")
    }

    #[test]
    fn model_switch_popup_renders_all_choices_and_defaults_to_cancel() {
        let mut app = App::new(
            PathBuf::from("/tmp"),
            "openrouter".into(),
            "original".into(),
            String::new(),
        );
        app.begin_model_switch(
            crate::app::ModelChoice {
                id: "openrouter:target".into(),
                provider: "openrouter".into(),
                model: "target".into(),
            },
            false,
        )
        .unwrap();
        app.model_switch.as_mut().unwrap().warning =
            Some(kit_core::protocols::acp::model_switch::Warning {
                token: 1,
                guarded_tokens: "120000".into(),
                target_window: 150000,
            });
        let screen = render(&mut app, 90, 24);
        for label in [
            "model context warning",
            "Estimated 120000 / 150000 tokens.",
            "80%",
            "Continue anyway",
            "Compact",
            "› Cancel",
        ] {
            assert!(screen.contains(label), "missing {label}");
        }
        assert!(!screen.contains("margin"));
        // Small terminals must not panic when a dialog is clipped.
        let _ = render(&mut app, 1, 1);
    }

    #[test]
    fn storage_warning_is_visible_without_logs_and_clears_on_recovery() {
        let mut app = App::new(
            PathBuf::from("/tmp"),
            "openai".into(),
            "gpt".into(),
            "127.0.0.1:7331".into(),
        );
        app.apply(Update::Runtime(RuntimeEvent::StorageStatus {
            pending: true,
            exhausted: false,
        }));
        assert!(!app.show_logs);
        assert!(render(&mut app, 80, 24).contains("Memory-only storage"));
        app.blocks.push(Block::Agent("response".into()));
        assert!(render(&mut app, 80, 24).contains("Memory-only storage"));
        app.start_session("next".into());
        assert!(render(&mut app, 80, 24).contains("Memory-only storage"));
        app.apply(Update::Runtime(RuntimeEvent::StorageStatus {
            pending: false,
            exhausted: false,
        }));
        assert!(!render(&mut app, 80, 24).contains("Memory-only storage"));
        app.apply(Update::Runtime(RuntimeEvent::StorageStatus {
            pending: false,
            exhausted: true,
        }));
        assert!(render(&mut app, 80, 24).contains("Storage exhausted"));
    }

    #[test]
    fn header_shows_only_active_execution_modes() {
        let mut app = App::new(
            PathBuf::from("/tmp"),
            "openai".into(),
            "gpt".into(),
            String::new(),
        );
        app.execution_modes = [("ultra", true), ("persistent", false)].into();
        let start = render(&mut app, 100, 24);
        assert!(start.contains("ultra"), "{start}");
        assert!(!start.contains("persistent"), "{start}");
        app.execution_modes.insert("persistent", true);
        app.reasoning_effort = "high".into();
        let narrow = render(&mut app, 50, 24);
        assert!(narrow.contains("effort high"), "{narrow}");
        app.blocks.push(Block::Agent("response".into()));
        let compact = render(&mut app, 100, 24);
        assert!(
            compact.contains("ultra") && compact.contains("persistent"),
            "{compact}"
        );
    }

    #[test]
    fn command_popup_renders_in_start_and_compact_layouts() {
        let mut app = App::new(
            PathBuf::from("/tmp"),
            "openai".into(),
            "gpt".into(),
            "127.0.0.1:7331".into(),
        );
        app.paste("/mo");
        let start = render(&mut app, 80, 24);
        assert!(start.contains("commands"), "{start}");
        assert!(start.contains("/model"), "{start}");
        assert!(start.contains("Choose a model"), "{start}");

        app.blocks.push(Block::Agent("session response".into()));
        app.phase = Phase::Working;
        let compact = render(&mut app, 80, 24);
        assert!(compact.contains("/model"), "{compact}");
        assert!(compact.contains("Choose a model"), "{compact}");
    }

    #[test]
    fn fork_point_dialog_and_provisional_banner_render_cleanly() {
        let mut app = App::new(
            PathBuf::from("/tmp"),
            "openai".into(),
            "gpt".into(),
            "127.0.0.1:7331".into(),
        );
        app.can_fork = true;
        app.apply(Update::UserMessage {
            id: "u1".into(),
            text: "design the parser".into(),
            images: Vec::new(),
            append: false,
        });
        app.apply(Update::AgentMessage {
            id: "a1".into(),
            text: "here is the parser design".into(),
            append: false,
        });
        app.apply(Update::SessionCursor {
            cursor_id: "cur-u1".into(),
            anchor: Some(super::super::app::ForkCursorAnchor::BeforeUserMessage(
                "u1".into(),
            )),
            forkable: Some(true),
        });
        app.apply(Update::SessionCursor {
            cursor_id: "cur-a1".into(),
            anchor: Some(super::super::app::ForkCursorAnchor::AfterAgentMessage(
                "a1".into(),
            )),
            forkable: Some(true),
        });
        app.fork_point_dialog = Some(super::super::app::ForkPointDialog {
            filter: super::super::app::ForkPointFilter::All,
            query: String::new(),
            selected: 1,
            selected_cursor_id: Some("cur-a1".into()),
            parked_draft: None,
        });
        let dialog_frame = render(&mut app, 90, 24);
        assert!(
            dialog_frame.contains("branch from earlier point"),
            "{dialog_frame}"
        );
        assert!(dialog_frame.contains("design the parser"), "{dialog_frame}");
        assert!(
            dialog_frame.contains("here is the parser design"),
            "{dialog_frame}"
        );
        assert!(native_links_obscured(&app));

        // Narrow terminal renders without panicking.
        let _ = render(&mut app, 36, 12);

        // Provisional checkout banner and composer title render cleanly.
        app.fork_point_dialog = None;
        app.pending_fork_checkout = Some(super::super::app::PendingForkCheckout {
            cursor_id: "cur-u1".into(),
            anchor_preview: "design the parser".into(),
            initial_prompt: "design the parser".into(),
            initial_attachments: Vec::new(),
            parked_draft: String::new(),
            parked_attachments: Vec::new(),
            revoked: false,
        });
        app.paste("design the parser v2");
        let banner_frame = render(&mut app, 90, 24);
        assert!(banner_frame.contains("branch before"), "{banner_frame}");
        assert!(banner_frame.contains("design the parser"), "{banner_frame}");
        assert!(banner_frame.contains("branch prompt"), "{banner_frame}");
        let _ = render(&mut app, 40, 12);
    }

    #[test]
    fn command_popup_obscures_native_links_and_clears_stale_footprints() {
        let mut app = App::new(
            PathBuf::from("/tmp"),
            "openai".into(),
            "gpt".into(),
            "127.0.0.1:7331".into(),
        );
        app.blocks.push(Block::Agent(
            "[visible link](https://example.com/target)".into(),
        ));
        app.phase = Phase::Working;
        let capture = Capture::default();
        let mut terminal = Terminal::with_options(
            HyperlinkBackend::new(capture.clone()),
            ratatui::TerminalOptions {
                viewport: ratatui::Viewport::Fixed(ratatui::layout::Rect::new(0, 0, 50, 10)),
            },
        )
        .unwrap();
        let mut images = ImageRuntime::disabled();
        let destination = "https://example.com/target\x1b\\";
        for obscured in [false, true, true, false] {
            if obscured && !native_links_obscured(&app) {
                app.paste("/");
            } else if !obscured {
                app.handle_key(KeyEvent::new(KeyCode::Esc, KeyModifiers::NONE));
            }
            hyperlinks::draw(&mut terminal, |frame| {
                draw(frame, &mut app, &mut images);
                assert_eq!(native_links_obscured(&app), obscured);
                assert!(app.row_links.iter().flatten().next().is_some());
                FrameLinks {
                    rows: app.row_links.clone(),
                    left: app.transcript_left,
                    top: app.transcript_top,
                    obscured,
                }
            })
            .unwrap();
            let output = String::from_utf8(capture.bytes()).unwrap();
            let opened = output.split("\x1b]8;").skip(1).any(|part| {
                part.split_once(';').is_some_and(|(params, rest)| {
                    params.starts_with("id=kit-") && rest.starts_with(destination)
                })
            });
            assert_eq!(opened, !obscured);
            capture.clear();
        }
    }

    #[test]
    fn command_popup_handles_tiny_terminals_and_disappears_after_dismissal() {
        let mut app = App::new(
            PathBuf::from("/tmp"),
            "openai".into(),
            "gpt".into(),
            "127.0.0.1:7331".into(),
        );
        app.paste("/");
        let _ = render(&mut app, 8, 2);
        app.handle_key(KeyEvent::new(KeyCode::Esc, KeyModifiers::NONE));
        let dismissed = render(&mut app, 80, 24);
        assert!(!dismissed.contains(" commands "), "{dismissed}");
    }

    #[test]
    fn session_dialog_renders_custom_names_and_inline_rename_states() {
        let mut app = App::new(
            PathBuf::from("/tmp/project"),
            "provider".into(),
            "model".into(),
            "127.0.0.1:7331".into(),
        );
        app.session_choices = vec![kit_core::session::CatalogEntry {
            additional_directories: Vec::new(),
            id: "s-abc123".into(),
            title: Some("OAuth token bug".into()),
            preview: Some("Preview remains available".into()),
            is_subagent: false,
            updated_at: 0,
            session_incarnation: None,
            forked_from: None,
            forked_from_incarnation: None,
        }];
        app.session_dialog = Some(SessionDialog {
            selected: 0,
            rename: None,
        });

        let browsing = render(&mut app, 88, 10);
        assert!(browsing.contains("OAuth token bug"), "{browsing}");
        assert!(browsing.contains("Preview remains available"), "{browsing}");

        assert!(browsing.contains("r rename"), "{browsing}");
        assert!(!browsing.contains("f fork"), "{browsing}");

        app.can_fork = true;
        let forkable = render(&mut app, 88, 10);
        assert!(forkable.contains("f fork"), "{forkable}");
        assert!(forkable.contains("esc close"), "{forkable}");

        let narrow_forkable = render(&mut app, 56, 10);
        assert!(narrow_forkable.contains("f fork"), "{narrow_forkable}");
        assert!(narrow_forkable.contains("esc close"), "{narrow_forkable}");

        app.session_picker_fork_on_enter = true;
        let startup_fork = render(&mut app, 88, 10);
        assert!(startup_fork.contains("enter fork"), "{startup_fork}");
        assert!(!startup_fork.contains("f fork"), "{startup_fork}");
        app.session_picker_fork_on_enter = false;
        app.can_fork = false;

        let tiny_browsing = render(&mut app, 40, 3);
        assert!(tiny_browsing.contains("s-abc123"), "{tiny_browsing}");

        app.session_dialog.as_mut().unwrap().rename =
            Some(SessionRename::Editing("New name".into()));
        let editing = render(&mut app, 54, 10);
        assert!(editing.contains("rename: New name"), "{editing}");
        assert!(editing.contains("enter save"), "{editing}");
        let tiny_editing = render(&mut app, 40, 4);
        assert!(tiny_editing.contains("s-abc123"), "{tiny_editing}");
        assert!(tiny_editing.contains("rename: New name"), "{tiny_editing}");

        app.session_dialog.as_mut().unwrap().rename = Some(SessionRename::ConfirmClear);
        let confirming = render(&mut app, 32, 8);
        assert!(
            confirming.contains("Clear the custom name?"),
            "{confirming}"
        );
        assert!(confirming.contains("enter clear name"), "{confirming}");

        app.session_choices[0].title = Some("界".repeat(100));
        app.session_dialog.as_mut().unwrap().rename = None;
        let narrow = render(&mut app, 20, 6);
        assert!(narrow.contains('…'), "{narrow}");

        // Lineage tree connectors and orphan fork indicators render in /sessions.
        app.apply(crate::app::Update::SessionCatalog(Ok(vec![
            kit_core::session::CatalogEntry {
                additional_directories: Vec::new(),
                id: "fork-child".into(),
                title: Some("Branch B".into()),
                preview: None,
                is_subagent: false,
                updated_at: 2_000,
                session_incarnation: Some("inc-fork-child".into()),
                forked_from: Some("root-parent".into()),
                forked_from_incarnation: Some("inc-root-parent".into()),
            },
            kit_core::session::CatalogEntry {
                additional_directories: Vec::new(),
                id: "root-parent".into(),
                title: Some("Original".into()),
                preview: None,
                is_subagent: false,
                updated_at: 1_000,
                session_incarnation: Some("inc-root-parent".into()),
                forked_from: None,
                forked_from_incarnation: None,
            },
            kit_core::session::CatalogEntry {
                additional_directories: Vec::new(),
                id: "orphan-fork".into(),
                title: Some("Orphan".into()),
                preview: None,
                is_subagent: false,
                updated_at: 500,
                session_incarnation: Some("inc-orphan".into()),
                forked_from: Some("gone-parent".into()),
                forked_from_incarnation: Some("inc-gone".into()),
            },
        ])));
        let tree = render(&mut app, 88, 10);
        assert!(tree.contains("root-parent"), "{tree}");
        assert!(tree.contains("└─ "), "{tree}");
        assert!(tree.contains("fork-child"), "{tree}");
        assert!(tree.contains("↳ gone-parent"), "{tree}");

        // Orphan fork with ordinary 23-char session and parent IDs keeps its name
        // visible at 70 columns and shows the full parent ID in selected-row details.
        app.apply(crate::app::Update::SessionCatalog(Ok(vec![
            kit_core::session::CatalogEntry {
                additional_directories: Vec::new(),
                id: "s-1735689600000-12345-2".into(),
                title: Some("Research branch".into()),
                preview: None,
                is_subagent: false,
                updated_at: 1_735_689_600_000,
                session_incarnation: None,
                forked_from: Some("s-1735689600000-12345-1".into()),
                forked_from_incarnation: None,
            },
        ])));
        let orphan_70 = render(&mut app, 70, 10);
        assert!(orphan_70.contains("Research branch"), "{orphan_70}");
        assert!(orphan_70.contains("s-1735689600000-12345-1"), "{orphan_70}");

        // Deeply nested forks also keep their title visible at 70 columns.
        let deep_ids = [
            ("s-1735689600000-12345-0", None, "Root"),
            (
                "s-1735689600000-12345-1",
                Some("s-1735689600000-12345-0"),
                "Level 1",
            ),
            (
                "s-1735689600000-12345-2",
                Some("s-1735689600000-12345-1"),
                "Level 2",
            ),
            (
                "s-1735689600000-12345-3",
                Some("s-1735689600000-12345-2"),
                "Level 3",
            ),
            (
                "s-1735689600000-12345-4",
                Some("s-1735689600000-12345-3"),
                "Level 4",
            ),
            (
                "s-1735689600000-12345-5",
                Some("s-1735689600000-12345-4"),
                "Deep leaf title",
            ),
        ];
        app.apply(crate::app::Update::SessionCatalog(Ok(deep_ids
            .into_iter()
            .enumerate()
            .map(|(i, (id, parent, title))| kit_core::session::CatalogEntry {
                additional_directories: Vec::new(),
                id: id.into(),
                title: Some(title.into()),
                preview: None,
                is_subagent: false,
                updated_at: 1_735_689_600_000 + i as u64,
                session_incarnation: Some(format!("inc-{id}")),
                forked_from: parent.map(str::to_owned),
                forked_from_incarnation: parent.map(|p| format!("inc-{p}")),
            })
            .collect())));
        app.session_dialog.as_mut().unwrap().selected = 5;
        let deep_70 = render(&mut app, 70, 12);
        assert!(deep_70.contains("Deep leaf title"), "{deep_70}");
        assert!(deep_70.contains("…+1 "), "{deep_70}");
        assert!(
            deep_70.contains("forked from s-1735689600000-12345-4"),
            "{deep_70}"
        );

        // Rejected cycle edges are never rendered as orphan links.
        app.apply(crate::app::Update::SessionCatalog(Ok(vec![
            kit_core::session::CatalogEntry {
                additional_directories: Vec::new(),
                id: "a".into(),
                title: Some("Alpha".into()),
                preview: None,
                is_subagent: false,
                updated_at: 2_000,
                session_incarnation: Some("inc-a".into()),
                forked_from: Some("b".into()),
                forked_from_incarnation: Some("inc-b".into()),
            },
            kit_core::session::CatalogEntry {
                additional_directories: Vec::new(),
                id: "b".into(),
                title: Some("Beta".into()),
                preview: None,
                is_subagent: false,
                updated_at: 1_000,
                session_incarnation: Some("inc-b".into()),
                forked_from: Some("a".into()),
                forked_from_incarnation: Some("inc-a".into()),
            },
        ])));
        let cyclic_render = render(&mut app, 88, 10);
        assert!(!cyclic_render.contains("(↳ a)"), "{cyclic_render}");
        assert!(!cyclic_render.contains("forked from a"), "{cyclic_render}");
    }

    #[test]
    fn agents_panel_is_hidden_before_the_first_transcript_block() {
        let mut app = panel_app(1);
        assert!(app.blocks.is_empty());
        app.handle_key(KeyEvent::new(KeyCode::Char('r'), KeyModifiers::CONTROL));

        for (width, height) in [(120, 30), (80, 12)] {
            let screen = render(&mut app, width, height);
            assert!(screen.contains("█▀▄ █  █▄"), "{screen}");
            assert!(!screen.contains("agent roster"), "{screen}");
            assert!(!screen.contains("Scout 0"), "{screen}");
        }
    }

    #[test]
    fn pending_prompts_render_above_input_until_delivery() {
        let mut app = App::new(
            PathBuf::from("/Users/dev/projects/kit"),
            "openai-subscription".into(),
            "gpt-5.4".into(),
            "127.0.0.1:7331".into(),
        );
        app.can_steer = true;
        app.apply(Update::State(StateUpdate::Running(
            RunningStateUpdate::new(),
        )));
        app.start_prompt(
            "first".to_owned().into(),
            crate::app::SubmittedPrompt {
                text: "first pending".into(),
                attachments: vec![],
            },
            Some(crate::wire::PromptDelivery::Steer),
        );
        app.start_prompt(
            "second".to_owned().into(),
            crate::app::SubmittedPrompt {
                text: "second pending".into(),
                attachments: vec![],
            },
            Some(crate::wire::PromptDelivery::Steer),
        );

        let frame = render(&mut app, 80, 18);
        let first = frame.find("first pending").expect("first steer");
        let second = frame.find("second pending").expect("second steer");
        let input = frame.find("steer kit…").expect("steering input");
        assert!(first < second && second < input, "{frame}");
        assert_eq!(frame.matches("⇥ steer").count(), 2, "{frame}");
        assert!(
            !app.blocks
                .iter()
                .any(|block| matches!(block, Block::User(_)))
        );

        app.apply(Update::UserMessage {
            id: "first".into(),
            text: "first pending".into(),
            images: Vec::new(),
            append: false,
        });
        app.apply(Update::PromptSettled {
            id: "first".to_owned().into(),
            result: Ok("first".into()),
        });
        let frame = render(&mut app, 80, 18);
        assert_eq!(frame.matches("⇥ steer").count(), 1, "{frame}");
        assert_eq!(app.pending_prompts.len(), 1);
        assert!(
            matches!(app.blocks.last(), Some(Block::User(message)) if message.text == "first pending")
        );
    }

    #[test]
    fn queued_controls_are_discoverable_and_selection_scrolls_into_view() {
        use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
        let mut app = App::new(
            PathBuf::from("/tmp"),
            "provider".into(),
            "model".into(),
            "a2a".into(),
        );
        for index in 0..8 {
            app.start_prompt(
                index.to_string().into(),
                crate::app::SubmittedPrompt {
                    text: format!("queued text {index}"),
                    attachments: vec![],
                },
                Some(crate::wire::PromptDelivery::Steer),
            );
        }
        assert!(render(&mut app, 100, 18).contains("F2 queue"));
        app.handle_key(KeyEvent::new(KeyCode::F(2), KeyModifiers::NONE));
        let first = render(&mut app, 100, 18);
        assert!(first.contains("▶ steer 1  queued text 0"), "{first}");
        assert!(!first.contains("⏎ edit"), "{first}");
        assert!(first.contains("del cancel request"), "{first}");
        for _ in 0..7 {
            app.handle_key(KeyEvent::new(KeyCode::Down, KeyModifiers::NONE));
        }
        let last = render(&mut app, 100, 18);
        assert!(last.contains("▶ steer 8  queued text 7"), "{last}");
        assert!(last.contains("[8/8]"), "{last}");
        app.prompt_cancel_sent(&"7".to_owned().into());
        let cancelling = render(&mut app, 100, 18);
        assert!(cancelling.contains("cancelling [8/8]"), "{cancelling}");
        assert!(!cancelling.contains("del cancel request"), "{cancelling}");
    }

    #[test]
    fn drained_queue_shows_composer_handoff_hint_without_selector_focus() {
        use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
        let mut app = App::new(
            PathBuf::from("/tmp"),
            "provider".into(),
            "model".into(),
            "a2a".into(),
        );
        app.paste("draft");
        app.start_prompt(
            "pending".to_owned().into(),
            crate::app::SubmittedPrompt {
                text: "queued".into(),
                attachments: vec![],
            },
            Some(crate::wire::PromptDelivery::Steer),
        );
        app.handle_key(KeyEvent::new(KeyCode::F(2), KeyModifiers::NONE));
        app.apply(Update::PromptSettled {
            id: "pending".to_owned().into(),
            result: Ok("message".into()),
        });
        assert!(!app.queue_focused);
        let frame = render(&mut app, 100, 18);
        assert!(frame.contains("queue closed · type / ←→ / esc"), "{frame}");
        assert!(!frame.contains("esc back"), "{frame}");
        app.handle_key(KeyEvent::new(KeyCode::Left, KeyModifiers::NONE));
        assert!(!render(&mut app, 100, 18).contains("queue closed"));
    }

    #[test]
    fn empty_queue_keeps_the_composer_hint() {
        use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
        let mut app = App::new(
            PathBuf::from("/tmp"),
            "provider".into(),
            "model".into(),
            "a2a".into(),
        );
        app.handle_key(KeyEvent::new(KeyCode::F(2), KeyModifiers::NONE));
        let frame = render(&mut app, 100, 18);
        assert!(!app.queue_focused);
        assert!(frame.contains("no pending messages"), "{frame}");
        assert!(frame.contains("⏎ send"), "{frame}");
        assert!(!frame.contains("esc back"), "{frame}");
    }

    #[test]
    fn unknown_tool_timing_is_explicit_and_has_no_lane_clock() {
        let mut app = App::new(
            PathBuf::from("/tmp"),
            "provider".into(),
            "model".into(),
            "a2a".into(),
        );
        for (id, title) in [("parent", "compose"), ("child", "shell")] {
            app.apply_at(
                crate::app::Update::ToolStarted {
                    id: id.into(),
                    title: title.into(),
                    kind: Default::default(),
                    script: None,
                    backgrounded: false,
                },
                None,
            );
        }
        app.apply_at(
            crate::app::Update::ToolParent {
                id: "child".into(),
                parent: Some("parent".into()),
            },
            None,
        );
        let child = app.tool_call("child").unwrap();
        assert!(super::lane_clock(&app, child).is_none());
        let header = super::tool_header(&app, child, false, 100, 1);
        let text = header
            .spans
            .iter()
            .map(|span| span.content.as_ref())
            .collect::<String>();
        assert!(text.contains("timing unknown"), "{text}");
        assert!(!text.contains("0ms"), "{text}");
        assert_eq!(
            super::timing_label(Some(7_000)),
            super::theme::duration(7_000)
        );
    }

    #[test]
    fn completed_turn_duration_is_rendered() {
        let mut app = App::new(
            PathBuf::from("/Users/dev/projects/kit"),
            "openai-subscription".into(),
            "gpt-5.4".into(),
            "127.0.0.1:7331".into(),
        );
        app.blocks.push(Block::TurnDuration {
            background: 0,
            since_prompt: Some(788_645_000),
        });

        let frame = render(&mut app, 80, 12);

        assert!(frame.contains("· 1w2d 3h04m05s"), "{frame}");
        assert!(!frame.contains("so far"), "{frame}");

        app.blocks.push(Block::TurnDuration {
            background: 2,
            since_prompt: Some(788_646_000),
        });
        let frame = render(&mut app, 80, 12);
        assert!(
            frame.contains("· ◔ 2 in background · 1w2d 3h04m06s so far"),
            "{frame}"
        );
    }

    #[test]
    fn labels_compaction_while_it_is_running() {
        let mut app = App::new(
            PathBuf::from("/Users/dev/projects/kit"),
            "openai-subscription".into(),
            "gpt-5.4".into(),
            "127.0.0.1:7331".into(),
        );
        app.push_user("continue".into());
        app.apply(Update::Runtime(RuntimeEvent::CompactionStarted));
        let frame = render(&mut app, 80, 20);
        assert!(frame.contains("compacting context"));
    }

    #[test]
    fn active_compose_keeps_the_full_transcript_layout() {
        let mut app = sample();

        render(&mut app, 120, 40);

        assert!(app.transcript_width > 100, "{}", app.transcript_width);
    }

    #[test]
    fn ctrl_g_focuses_roster_without_hiding_root_transcript() {
        for width in [60, 120] {
            let mut app = panel_app(2);
            app.push_user("keep the root transcript visible".into());
            app.editor.insert_str("retained root draft");

            app.handle_key(KeyEvent::new(KeyCode::Char('g'), KeyModifiers::CONTROL));
            let frame = render(&mut app, width, 24);

            assert!(app.agents_keyboard_focus);
            assert!(app.child_focus.is_none());
            assert!(
                frame.contains("keep the root transcript visible"),
                "{frame}"
            );
            assert!(frame.contains("Scout 0"), "{frame}");
            assert!(frame.contains("↑↓ Enter"), "{frame}");
            assert!(frame.contains("retained root draft"), "{frame}");
            assert!(app.transcript_width > 0);

            app.handle_key(KeyEvent::new(KeyCode::Char('g'), KeyModifiers::CONTROL));
            assert!(!app.agents_keyboard_focus);
            assert_eq!(app.editor.text(), "retained root draft");
        }
    }

    #[test]
    fn compose_source_stays_neutral() {
        let mut app = sample();

        let frame = render(&mut app, 120, 40);

        assert!(
            frame.contains("files = shell({ command: \"ls src\" })"),
            "{frame}"
        );
        assert!(!frame.contains(" # "), "{frame}");
        assert!(!frame.contains("resolved"), "{frame}");
        assert!(!frame.contains("iteration 1 running"), "{frame}");
        assert!(!frame.contains("shell running"), "{frame}");
        assert!(app.transcript_width > 100, "{}", app.transcript_width);
    }

    #[test]
    fn compose_title_uses_trimmed_intent_or_running_tools_fallback() {
        let mut app = sample();
        let fallback = render(&mut app, 100, 30);
        assert!(fallback.contains("Running tools."), "{fallback}");
        assert!(!fallback.contains("compose"), "{fallback}");

        app.apply(Update::ToolPatched {
            id: "call-1".into(),
            title: None,
            kind: None,
            status: None,
            script: None,
            output: None,
            images: None,
            append_output: false,
            intent: Some(Some("  Check every source file.  ".into())),
            backgrounded: false,
        });
        let intent = render(&mut app, 100, 30);
        assert!(intent.contains("Check every source file."), "{intent}");
        assert!(!intent.contains("Running tools."), "{intent}");
    }

    #[test]
    fn completed_compose_stays_collapsed_when_its_title_arrives_late() {
        let mut app = App::new(
            PathBuf::from("/Users/dev/projects/kit"),
            "openai-subscription".into(),
            "gpt-5.4".into(),
            "127.0.0.1:7331".into(),
        );
        app.apply(Update::ToolPatched {
            id: "late-title".into(),
            title: None,
            kind: None,
            status: Some(agent_client_protocol::v2::schema::ToolCallStatus::Completed),
            script: Some("return 1".into()),
            output: Some(vec!["1".into()]),
            images: None,
            append_output: false,
            intent: None,
            backgrounded: false,
        });
        app.apply(Update::ToolPatched {
            id: "late-title".into(),
            title: Some("compose".into()),
            kind: None,
            status: None,
            script: None,
            output: None,
            images: None,
            append_output: false,
            intent: None,
            backgrounded: false,
        });

        assert!(app.blocks.iter().any(|block| {
            matches!(block, Block::Tool(call) if call.id == "late-title" && call.is_compose() && !call.expanded)
        }));
    }

    #[test]
    fn completed_compose_defaults_collapsed_and_cycles_output_script_and_closed() {
        let mut app = sample();
        app.apply(Update::ToolPatched {
            title: None,
            kind: None,
            images: None,
            append_output: false,
            intent: None,
            id: "call-1".into(),
            status: Some(agent_client_protocol::v2::schema::ToolCallStatus::Completed),
            script: None,
            output: Some(vec!["compose result".into()]),
            backgrounded: false,
        });

        let collapsed = render(&mut app, 100, 30);
        assert!(collapsed.contains("▸ 1 line"), "{collapsed}");
        assert!(!collapsed.contains("compose result"), "{collapsed}");
        assert!(!collapsed.contains("files = shell"), "{collapsed}");

        app.toggle_last_output();
        let output = render(&mut app, 100, 30);
        assert!(output.contains("[output]"), "{output}");
        assert!(output.contains(" script "), "{output}");
        assert!(output.contains("compose result"), "{output}");
        assert!(!output.contains("files = shell"), "{output}");

        app.toggle_last_output();
        let script = render(&mut app, 100, 30);
        assert!(script.contains(" output "), "{script}");
        assert!(script.contains("[script]"), "{script}");
        assert!(script.contains("files = shell"), "{script}");
        assert!(!script.contains("compose result"), "{script}");

        app.toggle_last_output();
        let collapsed_again = render(&mut app, 100, 30);
        assert!(collapsed_again.contains("▸ 1 line"), "{collapsed_again}");
        assert!(!collapsed_again.contains("[output]"), "{collapsed_again}");
    }

    #[test]
    fn explicit_compose_view_survives_completion_and_later_messages() {
        let mut app = sample();
        app.toggle_last_output();
        app.toggle_last_output();
        app.apply(Update::ToolPatched {
            title: None,
            kind: None,
            images: None,
            append_output: false,
            intent: None,
            id: "call-1".into(),
            status: Some(agent_client_protocol::v2::schema::ToolCallStatus::Completed),
            script: None,
            output: Some(vec!["compose result".into()]),
            backgrounded: false,
        });

        app.apply(Update::AgentMessage {
            id: "after-compose".into(),
            text: "Moving on.".into(),
            append: true,
        });
        let compose_expanded = |app: &App| {
            app.blocks.iter().any(
                |block| matches!(block, Block::Tool(call) if call.id == "call-1" && call.expanded),
            )
        };
        assert!(compose_expanded(&app));

        app.toggle_last_output();
        app.apply(Update::ToolStarted {
            id: "call-2".into(),
            title: "shell".into(),
            kind: ToolKind::Execute,
            script: None,
            backgrounded: false,
        });
        assert!(compose_expanded(&app));
    }

    #[test]
    fn a_new_tool_collapses_the_previous_compose_output() {
        let mut app = sample();
        app.apply(Update::ToolPatched {
            title: None,
            kind: None,
            images: None,
            append_output: false,
            intent: None,
            id: "call-1".into(),
            status: Some(agent_client_protocol::v2::schema::ToolCallStatus::Completed),
            script: None,
            output: Some(vec!["compose result".into()]),
            backgrounded: false,
        });
        app.apply(Update::ToolStarted {
            id: "call-2".into(),
            title: "shell".into(),
            kind: ToolKind::Execute,
            script: None,
            backgrounded: false,
        });

        let previous = app.blocks.iter().find_map(|block| match block {
            Block::Tool(call) if call.id == "call-1" => Some(call),
            _ => None,
        });
        assert!(previous.is_some_and(|call| !call.expanded));
    }

    #[test]
    fn dock_is_capped_and_keeps_the_selected_entry_visible() {
        use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
        let mut app = App::new(
            PathBuf::from("/tmp"),
            "openai-subscription".into(),
            "gpt-5.4".into(),
            "127.0.0.1:7331".into(),
        );
        for index in 0..6 {
            if index == 5 {
                let frame = render(&mut app, 100, 24);
                assert!(frame.contains("… 2 more in the dock"), "{frame}");
                assert!(frame.contains("program 4"), "{frame}");
            }
            app.apply(Update::ToolStarted {
                id: format!("bg-{index}"),
                title: format!("program {index}"),
                kind: ToolKind::Other,
                script: Some("return 1".into()),
                backgrounded: true,
            });
        }
        for index in 0..3 {
            app.start_prompt(
                format!("steer-{index}").into(),
                crate::app::SubmittedPrompt {
                    text: format!("queued {index}"),
                    attachments: vec![],
                },
                Some(crate::wire::PromptDelivery::Steer),
            );
        }
        let dock = |frame: &str| {
            frame
                .lines()
                .filter(|line| line.contains("background  ") || line.contains("steer "))
                .count()
        };

        // Newest background call is focused by default and stays visible.
        let frame = render(&mut app, 100, 24);
        assert!(frame.contains("program 5"), "{frame}");
        assert!(frame.contains("… 6 more in the dock"), "{frame}");
        assert!(dock(&frame) <= super::MAX_DOCK_ROWS, "{frame}");

        app.focused_call_id = Some("bg-0".into());
        let frame = render(&mut app, 100, 24);
        assert!(frame.contains("program 0"), "{frame}");
        assert!(frame.contains("^k stop"), "{frame}");
        assert!(!frame.contains("background  program 5"), "{frame}");

        app.handle_key(KeyEvent::new(KeyCode::F(2), KeyModifiers::NONE));
        for _ in 0..2 {
            app.handle_key(KeyEvent::new(KeyCode::Down, KeyModifiers::NONE));
        }
        let frame = render(&mut app, 100, 24);
        assert!(frame.contains("▶ steer 3  queued 2"), "{frame}");
        assert!(frame.contains("[3/3]"), "{frame}");
        assert!(dock(&frame) <= super::MAX_DOCK_ROWS, "{frame}");
    }

    #[test]
    fn only_the_focused_call_shows_the_kill_hint() {
        let mut app = App::new(
            PathBuf::from("/tmp"),
            "openai-subscription".into(),
            "gpt-5.4".into(),
            "127.0.0.1:7331".into(),
        );
        for id in ["first", "second"] {
            app.apply(Update::ToolStarted {
                id: id.into(),
                title: format!("compose {id}"),
                kind: ToolKind::Other,
                script: Some("return 1".into()),
                backgrounded: true,
            });
        }
        fn dock(app: &mut App) -> Vec<String> {
            render(app, 100, 20)
                .lines()
                .filter(|line| line.trim_start().starts_with("◔ background  "))
                .map(str::to_owned)
                .collect()
        }

        let initial = dock(&mut app);
        let first = initial
            .iter()
            .find(|line| line.contains("compose first"))
            .unwrap();
        let second = initial
            .iter()
            .find(|line| line.contains("compose second"))
            .unwrap();
        assert!(!first.contains("^k stop"), "{initial:?}");
        assert!(second.contains("^k stop"), "{initial:?}");

        app.focused_call_id = Some("first".into());
        let selected = dock(&mut app);
        let first = selected
            .iter()
            .find(|line| line.contains("compose first"))
            .unwrap();
        let second = selected
            .iter()
            .find(|line| line.contains("compose second"))
            .unwrap();
        assert!(first.contains("^k stop"), "{selected:?}");
        assert!(!second.contains("^k stop"), "{selected:?}");
    }

    #[test]
    fn idle_stop_hint_requires_a_running_focused_background_call() {
        let mut app = sample();
        app.apply(Update::ToolStarted {
            id: "background".into(),
            title: "background program".into(),
            kind: ToolKind::Other,
            script: Some("return 1".into()),
            backgrounded: true,
        });
        app.apply(Update::ToolPatched {
            id: "call-1".into(),
            title: None,
            kind: None,
            status: Some(agent_client_protocol::v2::schema::ToolCallStatus::Completed),
            script: None,
            output: None,
            images: None,
            append_output: false,
            intent: None,
            backgrounded: false,
        });
        app.phase = Phase::Idle;
        app.focused_call_id = Some("call-1".into());
        assert!(!app.focus_call().unwrap().running());
        assert_eq!(app.background_calls().len(), 1);
        let frame = render(&mut app, 160, 24);
        assert!(!frame.contains("^k stop"), "{frame}");

        app.focused_call_id = Some("background".into());
        let frame = render(&mut app, 160, 24);
        assert!(frame.lines().last().unwrap().contains("^k stop"), "{frame}");
    }

    #[test]
    fn scrolls_back_through_a_long_transcript_with_the_log_pane_open() {
        let mut app = sample();
        app.apply(Update::ToolPatched {
            title: None,
            kind: None,
            images: None,
            append_output: false,
            intent: None,
            id: "call-1".into(),
            status: Some(agent_client_protocol::v2::schema::ToolCallStatus::Failed),
            script: None,
            output: Some(vec!["exit code 1".into()]),
            backgrounded: false,
        });
        app.apply(Update::State(StateUpdate::Idle(
            IdleStateUpdate::new().stop_reason(StopReason::EndTurn),
        )));
        app.apply(Update::Log("warn: retrying provider request".into()));
        app.show_logs = true;
        for index in 0..12 {
            app.push_user(format!("follow-up number {index}"));
            app.apply(Update::test_text(format!("answer number {index}")));
        }
        app.apply(Update::State(StateUpdate::Idle(
            IdleStateUpdate::new().stop_reason(StopReason::EndTurn),
        )));
        let _ = render(&mut app, 100, 24);
        app.scroll_by(-6);
        let frame = render(&mut app, 100, 24);
        println!("{frame}");
        assert!(!app.follow);
        assert!(frame.contains("agent log"));
        assert!(frame.contains("retrying provider request"));
        assert!(!frame.contains("follow-up number 11"));
    }

    #[test]
    fn grows_and_wraps_the_prompt_instead_of_running_past_the_edge() {
        let mut app = App::new(
            PathBuf::from("/tmp/kit"),
            "openai-subscription".into(),
            "gpt-5.4".into(),
            "0:0".into(),
        );
        for word in "explain how the compose tool dispatches hidden children and \
                     everything internal to it. give me a plan"
            .split(' ')
        {
            for character in word.chars() {
                app.editor.insert_char(character);
            }
            app.editor.insert_char(' ');
        }
        let frame = render(&mut app, 60, 20);
        println!("{frame}");
        assert!(frame.contains("explain how the compose tool dispatches hidden"));
        assert!(frame.contains("children and everything internal to it"));

        // A prompt taller than the cap scrolls inside the box instead of
        // pushing the transcript off the screen.
        for _ in 0..40 {
            app.editor.insert_str("more text to type ");
        }
        let frame = render(&mut app, 60, 20);
        let rows = frame.lines().collect::<Vec<_>>();
        let rainbow = rows
            .iter()
            .rposition(|row| row.trim_start().starts_with('▔'))
            .expect("prompt rainbow");
        let status = rows
            .iter()
            .skip(rainbow + 1)
            .position(|row| row.contains("send"))
            .map(|offset| rainbow + 1 + offset)
            .expect("status row");
        assert_eq!(status - rainbow - 4, MAX_PROMPT_ROWS);
        assert!(frame.contains("message kit") || frame.contains("more text"));
    }

    #[test]
    fn start_screen_stays_stable_as_the_prompt_grows() {
        let mut app = App::new(
            PathBuf::from("/tmp/kit"),
            "openai-subscription".into(),
            "gpt-5.4".into(),
            "0:0".into(),
        );
        let initial = render(&mut app, 60, 11);
        let prompt_width = app.prompt_width;
        app.editor.insert_str(&"wrapped prompt ".repeat(80));
        let grown = render(&mut app, 60, 11);

        assert!(initial.contains("by Speakeasy"));
        assert!(grown.contains("by Speakeasy"));
        assert!(grown.contains('▔'));
        assert_eq!(app.prompt_width, prompt_width);
    }

    #[test]
    fn compact_prompt_still_wraps_and_caps_after_submission() {
        let mut app = sample();
        app.editor.insert_str(&"more text to type ".repeat(80));
        let frame = render(&mut app, 60, 20);
        let rows = frame.lines().collect::<Vec<_>>();
        let status = rows
            .iter()
            .position(|row| row.contains("working"))
            .expect("status row");
        let bottom = status - 1;
        let top = rows[..bottom]
            .iter()
            .rposition(|row| row.starts_with('╭'))
            .expect("prompt top border");
        let prompt = &rows[top + 1..bottom];

        assert_eq!(prompt.len(), MAX_PROMPT_ROWS);
        assert!(
            prompt
                .iter()
                .all(|row| row.starts_with('│') && row.ends_with('│'))
        );
        assert!(rows[bottom].starts_with('╰'));
    }

    #[test]
    fn replacing_code_before_next_frame_invalidates_old_copy_targets() {
        use crossterm::event::MouseButton;
        let mut app = App::new(
            PathBuf::from("/tmp/kit"),
            "test".into(),
            "test".into(),
            "0:0".into(),
        );
        app.apply(Update::AgentMessage {
            id: "code".into(),
            text: "```\nold code\n```".into(),
            append: false,
        });
        let _ = render(&mut app, 80, 24);
        let row = app.row_code.iter().position(Option::is_some).unwrap();
        app.apply(Update::AgentMessage {
            id: "code".into(),
            text: "```\nnew code\n```".into(),
            append: false,
        });
        for kind in [
            MouseEventKind::Down(MouseButton::Left),
            MouseEventKind::Up(MouseButton::Left),
        ] {
            let action = app.handle_mouse(MouseEvent {
                kind,
                column: app.transcript_left as u16,
                row: (app.transcript_top + row) as u16,
                modifiers: KeyModifiers::NONE,
            });
            assert!(!matches!(action, Action::Copy(_)));
        }
        let _ = render(&mut app, 80, 24);
        let row = app.row_code.iter().position(Option::is_some).unwrap();
        let mut action = Action::None;
        for kind in [
            MouseEventKind::Down(MouseButton::Left),
            MouseEventKind::Up(MouseButton::Left),
        ] {
            action = app.handle_mouse(MouseEvent {
                kind,
                column: app.transcript_left as u16,
                row: (app.transcript_top + row) as u16,
                modifiers: KeyModifiers::NONE,
            });
        }
        assert!(matches!(action, Action::Copy(text) if text == "new code"));
    }

    #[test]
    fn clicking_a_code_block_copies_exact_content() {
        use crossterm::event::{KeyModifiers, MouseButton, MouseEvent, MouseEventKind};

        let mut app = sample();
        let frame = render(&mut app, 100, 24);
        let row = frame
            .lines()
            .position(|line| line.contains("│ cargo check"))
            .expect("code row is on screen");

        app.handle_mouse(MouseEvent {
            kind: MouseEventKind::Down(MouseButton::Left),
            column: 5,
            row: u16::try_from(row).unwrap(),
            modifiers: KeyModifiers::NONE,
        });
        let action = app.handle_mouse(MouseEvent {
            kind: MouseEventKind::Up(MouseButton::Left),
            column: 5,
            row: u16::try_from(row).unwrap(),
            modifiers: KeyModifiers::NONE,
        });

        let Action::Copy(text) = action else {
            panic!("expected code copy action");
        };
        assert_eq!(text, "cargo check");
    }

    #[test]
    fn folds_raw_tool_output_until_the_card_is_clicked() {
        use crossterm::event::{KeyModifiers, MouseButton, MouseEvent, MouseEventKind};

        let mut app = sample();
        if let Some(Block::Tool(call)) = app.blocks.last_mut() {
            call.title = "shell".into();
            call.expanded = false;
        }
        app.apply(Update::ToolPatched {
            title: None,
            kind: None,
            images: None,
            append_output: false,
            intent: None,
            id: "call-1".into(),
            status: Some(agent_client_protocol::v2::schema::ToolCallStatus::Completed),
            script: None,
            output: Some(
                (0..40)
                    .map(|index| format!("output line {index}"))
                    .collect(),
            ),
            backgrounded: false,
        });
        let frame = render(&mut app, 100, 24);
        println!("{frame}");
        assert!(frame.contains("▸ 40 lines"));
        assert!(!frame.contains("output line 39"));

        let row = frame
            .lines()
            .position(|line| line.contains("▸ 40 lines"))
            .expect("fold row is on screen");
        for kind in [
            MouseEventKind::Down(MouseButton::Left),
            MouseEventKind::Up(MouseButton::Left),
        ] {
            app.handle_mouse(MouseEvent {
                kind,
                column: 6,
                row: u16::try_from(row).unwrap(),
                modifiers: KeyModifiers::NONE,
            });
        }
        let frame = render(&mut app, 100, 24);
        println!("{frame}");
        assert!(frame.contains("output line 39"));
    }

    #[test]
    fn selection_copy_rejoins_wrapped_lines_and_keeps_paragraphs() {
        use crate::app::Selection;

        let mut app = App::new(
            PathBuf::from("/tmp/kit"),
            "openai-subscription".into(),
            "gpt-5.4".into(),
            "0:0".into(),
        );
        let source = "alpha beta gamma delta epsilon zeta\n\nsecond paragraph";
        app.blocks.push(Block::Agent(source.into()));
        let frame = render(&mut app, 30, 24);
        assert!(
            frame.lines().any(|line| line.contains("alpha beta")),
            "text should be on screen: {frame}"
        );
        assert!(
            !frame.lines().any(|line| line.contains("delta epsilon")),
            "paragraph should have wrapped: {frame}"
        );

        app.selection = Some(Selection {
            anchor: (0, 0),
            head: (
                app.total_lines.saturating_sub(1),
                app.transcript_width.saturating_sub(1),
            ),
        });
        assert_eq!(app.selection_text().as_deref(), Some(source));
    }

    #[test]
    fn selection_copy_does_not_add_spaces_to_hard_wrapped_tokens() {
        use crate::app::Selection;

        let mut app = App::new(
            PathBuf::from("/tmp/kit"),
            "openai-subscription".into(),
            "gpt-5.4".into(),
            "0:0".into(),
        );
        let source = "abcdefghijklmnopqrstuvwxyz0123456789";
        app.blocks.push(Block::Agent(source.into()));
        let _ = render(&mut app, 20, 24);
        assert!(app.total_lines > 1);

        app.selection = Some(Selection {
            anchor: (0, 0),
            head: (
                app.total_lines.saturating_sub(1),
                app.transcript_width.saturating_sub(1),
            ),
        });
        assert_eq!(app.selection_text().as_deref(), Some(source));
    }

    #[test]
    fn transcript_reflow_clears_display_coordinate_selection() {
        use crate::app::Selection;

        let mut app = sample();
        let _ = render(&mut app, 40, 24);
        app.selection = Some(Selection {
            anchor: (0, 0),
            head: (0, 2),
        });

        let _ = render(&mut app, 100, 24);
        assert!(app.selection.is_none());
    }

    #[test]
    fn selection_copy_strips_the_code_display_indent() {
        use crate::app::Selection;

        let mut app = sample();
        let frame = render(&mut app, 100, 24);
        let row = frame
            .lines()
            .position(|line| line.contains("│ cargo check"))
            .expect("code row is on screen");
        let line = app.scroll + (row - app.transcript_top);
        app.selection = Some(Selection {
            anchor: (line, 0),
            head: (line, app.transcript_width.saturating_sub(1)),
        });
        assert_eq!(app.selection_text().as_deref(), Some("cargo check"));
    }

    #[test]
    fn selection_copy_strips_empty_and_wrapped_code_gutters() {
        use crate::app::Selection;

        let mut app = App::new(
            PathBuf::from("/tmp/kit"),
            "openai-subscription".into(),
            "gpt-5.4".into(),
            "0:0".into(),
        );
        let code = "one\n\n  abcdefghijklmnopqrstuvwxyz0123456789\ntwo";
        app.blocks
            .push(Block::Agent(format!("```text\n{code}\n```")));
        let frame = render(&mut app, 24, 24);
        let first = frame
            .lines()
            .position(|line| line.contains("│ one"))
            .expect("first code row is on screen");
        let closing = frame
            .lines()
            .position(|line| line.contains("└─ text"))
            .expect("closing fence is on screen");
        app.selection = Some(Selection {
            anchor: (app.scroll + first - app.transcript_top, 0),
            head: (
                app.scroll + closing - app.transcript_top - 1,
                app.transcript_width.saturating_sub(1),
            ),
        });

        assert_eq!(app.selection_text().as_deref(), Some(code));
    }

    #[test]
    fn narrow_code_selection_preserves_source_indentation() {
        use crate::app::Selection;

        let mut app = App::new(
            PathBuf::from("/tmp/kit"),
            "openai-subscription".into(),
            "gpt-5.4".into(),
            "0:0".into(),
        );
        app.blocks.push(Block::Agent("```text\n 界x\n```".into()));
        let _ = render(&mut app, 5, 24);
        let rows = &app.transcript_cache[0]
            .as_ref()
            .expect("agent block is cached")
            .rows;
        let selected = rows
            .iter()
            .enumerate()
            .filter(|(_, row)| row.1.2 == Some(1))
            .map(|(index, _)| index)
            .collect::<Vec<_>>();
        app.selection = Some(Selection {
            anchor: (*selected.first().expect("code has a first row"), 0),
            head: (
                *selected.last().expect("code has a last row"),
                app.transcript_width.saturating_sub(1),
            ),
        });

        assert_eq!(app.selection_text().as_deref(), Some(" 界x"));
    }

    #[test]
    fn wrapped_prose_selection_preserves_space_before_styled_text() {
        use crate::app::Selection;

        let mut app = App::new(
            PathBuf::from("/tmp/kit"),
            "openai-subscription".into(),
            "gpt-5.4".into(),
            "0:0".into(),
        );
        app.blocks.push(Block::Agent("hello `x`".into()));
        let _ = render(&mut app, 9, 24);
        let rows = &app.transcript_cache[0]
            .as_ref()
            .expect("agent block is cached")
            .rows;
        app.selection = Some(Selection {
            anchor: (0, 0),
            head: (rows.len() - 1, app.transcript_width.saturating_sub(1)),
        });

        assert_eq!(app.selection_text().as_deref(), Some("hello `x`"));
    }

    #[test]
    fn dragging_selects_and_copy_shortcuts_copy_instead_of_clicking() {
        use crossterm::event::{
            KeyCode, KeyEvent, KeyEventKind, KeyModifiers, MouseButton, MouseEvent, MouseEventKind,
        };

        let mut app = sample();
        let frame = render(&mut app, 100, 24);
        let row = frame
            .lines()
            .position(|line| line.contains("• one"))
            .expect("bullet line is on screen");
        let row = u16::try_from(row).unwrap();
        let left = u16::try_from(app.transcript_left).unwrap();
        let mouse = |kind, column| MouseEvent {
            kind,
            column,
            row,
            modifiers: KeyModifiers::NONE,
        };

        app.handle_mouse(mouse(MouseEventKind::Down(MouseButton::Left), left + 2));
        app.handle_mouse(mouse(MouseEventKind::Drag(MouseButton::Left), left + 4));
        let action = app.handle_mouse(mouse(MouseEventKind::Up(MouseButton::Left), left + 4));
        assert!(
            matches!(action, Action::None),
            "releasing a drag must not click"
        );
        assert!(app.selection.is_some());

        let action = app.handle_key(KeyEvent {
            code: KeyCode::Char('y'),
            modifiers: KeyModifiers::CONTROL,
            kind: KeyEventKind::Press,
            state: crossterm::event::KeyEventState::NONE,
        });
        let Action::Copy(text) = action else {
            panic!("expected selection copy");
        };
        assert_eq!(text, "one");

        let frame = render(&mut app, 100, 24);
        assert!(frame.lines().last().unwrap().contains("^y copy selection"));
        assert!(!frame.contains("⌘c copy selection"));

        let action = app.handle_key(KeyEvent::new(KeyCode::Char('c'), KeyModifiers::SUPER));
        assert!(matches!(action, Action::Copy(text) if text == "one"));
        let frame = render(&mut app, 100, 24);
        assert!(frame.lines().last().unwrap().contains("⌘c copy selection"));
        assert!(!frame.contains("^y copy selection"));

        // The next press clears the selection.
        app.handle_mouse(mouse(MouseEventKind::Down(MouseButton::Left), left));
        assert!(app.selection.is_none());
        let action = app.handle_key(KeyEvent::new(KeyCode::Char('c'), KeyModifiers::SUPER));
        assert!(matches!(action, Action::None));
        let frame = render(&mut app, 100, 24);
        assert!(!frame.contains("copy selection"));
    }

    #[test]
    fn keeps_duplicate_and_wrapped_link_targets_exact() {
        let mut app = App::new(
            PathBuf::from("/tmp/kit"),
            "openai-subscription".into(),
            "gpt-5.4".into(),
            "0:0".into(),
        );
        let first = "https://first.example/a/very/long/path";
        let second = "https://second.example/a/very/long/path";
        app.blocks.push(Block::Agent(format!("[same]({first})")));
        app.blocks.push(Block::Agent(format!("[same]({second})")));

        let _ = render(&mut app, 28, 24);
        let all_urls: Vec<_> = app
            .row_links
            .iter()
            .flatten()
            .map(|hit| hit.url.as_str())
            .collect();
        assert!(all_urls.len() > 4, "URLs should have wrapped: {all_urls:?}");
        let mut targets = all_urls.clone();
        targets.dedup();
        assert_eq!(targets, [first, second]);
    }

    #[test]
    fn session_cost_is_shown_in_header_only_when_reported() {
        use agent_client_protocol::v2::schema::Cost;
        let mut app = sample();
        assert!(
            !render(&mut app, 160, 24)
                .lines()
                .next()
                .unwrap()
                .contains('$')
        );
        app.apply(Update::Usage {
            used: 1,
            size: 2,
            cost: agent_client_protocol::schema::MaybeUndefined::Value(Cost::new(0.0, "USD")),
        });
        assert!(
            render(&mut app, 160, 24)
                .lines()
                .next()
                .unwrap()
                .contains("$0.0000")
        );
        app.apply(Update::Usage {
            used: 1,
            size: 2,
            cost: agent_client_protocol::schema::MaybeUndefined::Value(Cost::new(1.2345, "EUR")),
        });
        assert!(
            render(&mut app, 160, 24)
                .lines()
                .next()
                .unwrap()
                .contains("EUR 1.2345")
        );
        assert_eq!(super::cost_label(0.000001, "USD"), "$<0.0001");
    }

    #[test]
    fn agent_rows_show_reported_cost() {
        let mut row = test_agent("Scout", SubagentStatus::Working, None, None, "Explore");
        row.cost = Some(agent_client_protocol::v2::schema::Cost::new(0.125, "USD"));
        let lines = agent_lines(&tree_row(&row, vec![], false, false), false, 0, 74_000, 48);
        assert!(line_text(&lines[2]).contains("$0.1250"));
    }

    #[test]
    fn shows_reported_context_usage_in_the_header() {
        let mut app = sample();
        app.apply(Update::Usage {
            used: 1_360,
            size: 272_000,
            cost: agent_client_protocol::schema::MaybeUndefined::Undefined,
        });
        app.session_id = Some("s-1770000000000-12345-0".into());

        let frame = render(&mut app, 120, 24);

        assert!(frame.contains(" kit ▏ kit"), "{frame}");
        assert!(frame.contains("gpt-5.4 · default"), "{frame}");
        assert!(frame.contains("▱▱▱▱▱▱▱▱┆▱▱ 0.5% 1k/272k"), "{frame}");
        assert!(frame.contains("s-1770000000000-12345-0"), "{frame}");
        assert!(frame.lines().any(|line| line == "━".repeat(120)));
        assert!(!frame.contains("ctx "));
    }

    #[test]
    fn clicking_the_session_id_copies_the_resume_command() {
        use crossterm::event::{KeyModifiers, MouseButton, MouseEvent, MouseEventKind};
        let mut app = sample();
        app.session_id = Some("s-1770000000000-12345-0".into());
        let frame = render(&mut app, 120, 24);
        let header = frame.lines().next().expect("header row");
        let column = header
            .find("s-1770000000000-12345-0")
            .expect("session id in header");
        let column = u16::try_from(header[..column].chars().count()).unwrap();

        let mut action = crate::app::Action::None;
        for kind in [
            MouseEventKind::Down(MouseButton::Left),
            MouseEventKind::Up(MouseButton::Left),
        ] {
            action = app.handle_mouse(MouseEvent {
                kind,
                column: column + 3,
                row: 0,
                modifiers: KeyModifiers::NONE,
            });
        }
        let crate::app::Action::Copy(command) = action else {
            panic!("clicking the session id should copy");
        };
        assert_eq!(
            command,
            "kit tui --root /Users/dev/projects/kit --resume s-1770000000000-12345-0"
        );
        assert_eq!(app.toast_text(), Some("copied resume command"));

        app.root = PathBuf::from("/Users/dev/my projects/kit");
        assert_eq!(
            app.resume_command().as_deref(),
            Some("kit tui --root '/Users/dev/my projects/kit' --resume s-1770000000000-12345-0")
        );
    }

    #[test]
    fn resume_command_quotes_shell_metacharacters_without_whitespace() {
        let mut app = sample();
        app.session_id = Some("session-1".into());
        for root in ["/tmp/it's", "/tmp/$HOME", "/tmp/$(pwd)", "/tmp/a;b", ""] {
            app.root = PathBuf::from(root);
            let command = app.resume_command().unwrap();
            assert!(command.starts_with("kit tui --root '"), "{command}");
            assert_eq!(
                shlex::split(&command).unwrap(),
                ["kit", "tui", "--root", root, "--resume", "session-1"]
            );
        }
    }

    #[test]
    fn remote_reconnect_clipboard_and_exit_use_current_session_and_quote_arguments() {
        let mut app = sample();
        app.root = PathBuf::from("/server/team's project");
        app.session_id = Some("s-current".into());
        let remote = kit_core::gateway::Remote {
            url: "https://gateway.example/kit?a=b&c=d".into(),
            credential_file: PathBuf::from("/client/team's credential"),
            session: Some("s-original".into()),
            no_replay: false,
        };
        let local = app.resume_command().unwrap();
        let command = crate::attachment_clipboard_text(&app, Some(&remote), local.clone());
        assert_eq!(
            command,
            "kit tui --root '/server/team'\\''s project' --remote 'https://gateway.example/kit?a=b&c=d' --remote-credential-file '/client/team'\\''s credential' --remote-session 's-current'"
        );
        assert_eq!(
            crate::attachment_clipboard_text(&app, None, local.clone()),
            local
        );
        for (transport, expected) in [(Some(&remote), &command), (None, &local)] {
            let mut output = Vec::new();
            crate::write_exit_message(&mut output, &app, transport).unwrap();
            let output = String::from_utf8(output).unwrap();
            assert!(output.contains(&format!("resume this session with:\n  {expected}\n")));
            if transport.is_some() {
                assert!(!output.contains(" --resume "), "{output}");
            }
        }
        let ordinary = "kit tui --root /another --resume s-other".to_string();
        assert_eq!(
            crate::attachment_clipboard_text(&app, Some(&remote), ordinary.clone()),
            ordinary
        );
        app.session_id = None;
        assert_eq!(
            crate::attachment_clipboard_text(&app, Some(&remote), local.clone()),
            local
        );
    }

    #[test]
    fn header_omits_a2a_when_no_listener_is_expected() {
        let mut app = sample();
        app.a2a.clear();
        let frame = render(&mut app, 240, 24);
        let header = frame.lines().next().expect("header row");
        assert!(!header.contains("a2a"), "{header}");
        assert!(!header.contains("allocating"), "{header}");

        app.a2a = "allocating…".into();
        let frame = render(&mut app, 240, 24);
        let header = frame.lines().next().expect("header row");
        assert!(header.contains("a2a allocating"), "{header}");
    }

    #[test]
    fn header_fitting_uses_terminal_column_width() {
        let mut app = sample();
        app.provider = "p".into();
        app.model = "模型".into();
        app.session_id = Some("s".into());

        let frame = render(&mut app, 35, 24);
        let header = frame.lines().next().expect("header row");

        assert!(header.contains("模"), "{header}");
        assert!(!header.contains("a2a"), "{header}");
    }

    #[test]
    fn short_terminals_keep_the_prompt_instead_of_the_header_rainbow() {
        let mut app = sample();

        let frame = render(&mut app, 80, 8);

        assert!(frame.contains("message kit…"));
        assert!(!frame.lines().any(|line| line == "━".repeat(80)));
    }

    #[test]
    fn highlights_only_the_known_new_token() {
        let known = prompt_lines(vec!["/new prompt".into()], "/new prompt", &[], false);
        assert_eq!(known[0].spans[0].content, "/new");
        assert_eq!(known[0].spans[0].style, crate::theme::accent());
        assert_eq!(known[0].spans[1].content, " prompt");

        let unknown = prompt_lines(vec!["/newer prompt".into()], "/newer prompt", &[], false);
        assert_eq!(unknown[0].spans.len(), 1);
        assert_eq!(unknown[0].spans[0].style, crate::theme::text());

        let advertised = vec![crate::command::Command::new("compact", "Compact context")];
        let dynamic = prompt_lines(
            vec!["/compact prompt".into()],
            "/compact prompt",
            &advertised,
            false,
        );
        assert_eq!(dynamic[0].spans[0].content, "/compact");
        assert_eq!(dynamic[0].spans[0].style, crate::theme::accent());
    }

    #[test]
    fn keeps_new_highlighted_when_the_real_editor_wraps_the_token() {
        let mut editor = crate::editor::Editor::default();
        editor.insert_str("/new prompt");
        let (rows, _) = editor.wrapped(2);
        let lines = prompt_lines(rows, editor.text(), &[], false);
        let highlighted = lines
            .iter()
            .flat_map(|line| &line.spans)
            .filter(|span| span.style == crate::theme::accent())
            .map(|span| span.content.as_ref())
            .collect::<String>();
        assert_eq!(highlighted, "/new");
        assert_eq!(lines[0].spans[0].content, "/n");
        assert_eq!(lines[1].spans[0].content, "ew");
    }

    #[test]
    fn highlights_file_paths_in_the_prompt() {
        let input = "review @src/tui/app.rs and name@example.com";
        let lines = prompt_lines(vec![input.into()], input, &[], false);
        let highlighted = lines[0]
            .spans
            .iter()
            .filter(|span| span.style == crate::theme::accent())
            .map(|span| span.content.as_ref())
            .collect::<String>();

        assert_eq!(highlighted, "@src/tui/app.rs");
    }

    #[test]
    fn highlights_wrapped_file_mention_when_first_row_scrolled_off() {
        let mut editor = crate::editor::Editor::default();
        editor.insert_str("prefix @src/tui/editor.rs suffix");
        let (ranges, _) = editor.row_ranges_with_cursor(12);
        // Render only the tail slice starting mid-token.
        let tail = super::prompt_lines_for_ranges(&ranges[1..], editor.text(), &[], false);
        let highlighted = tail
            .iter()
            .flat_map(|line| &line.spans)
            .filter(|span| span.style == crate::theme::accent())
            .map(|span| span.content.as_ref())
            .collect::<String>();
        let full = super::prompt_lines_for_ranges(&ranges, editor.text(), &[], false);
        let full_tail_highlighted = full[1..]
            .iter()
            .flat_map(|line| &line.spans)
            .filter(|span| span.style == crate::theme::accent())
            .map(|span| span.content.as_ref())
            .collect::<String>();
        assert!(!highlighted.is_empty());
        assert_eq!(highlighted, full_tail_highlighted);
    }

    #[test]
    fn dynamic_cache_entries_refresh_until_the_block_finishes() {
        let mut app = App::new(
            PathBuf::from("/tmp/kit"),
            "openai-subscription".into(),
            "gpt-5.4".into(),
            "0:0".into(),
        );
        app.apply(Update::test_thought("still thinking".into()));

        refresh_transcript_cache(&mut app, 40);
        let first_rows = app.transcript_cache[0].as_ref().unwrap().rows.as_ptr();
        refresh_transcript_cache(&mut app, 40);
        assert_ne!(
            app.transcript_cache[0].as_ref().unwrap().rows.as_ptr(),
            first_rows
        );

        app.apply(Update::test_text("done".into()));
        refresh_transcript_cache(&mut app, 40);
        assert!(!app.transcript_dynamic.contains(&0));
        let stable_rows = app.transcript_cache[0].as_ref().unwrap().rows.as_ptr();
        refresh_transcript_cache(&mut app, 40);
        assert_eq!(
            app.transcript_cache[0].as_ref().unwrap().rows.as_ptr(),
            stable_rows
        );
    }

    #[test]
    fn click_metadata_matches_visible_rows() {
        let mut app = App::new(
            PathBuf::from("/tmp/kit"),
            "openai-subscription".into(),
            "gpt-5.4".into(),
            "0:0".into(),
        );
        for index in 0..30 {
            app.blocks
                .push(Block::User(format!("old row {index}").into()));
        }
        app.blocks.push(Block::Agent(
            "[visible link](https://example.com/target)".into(),
        ));

        let _ = render(&mut app, 50, 10);

        assert_eq!(app.row_links.len(), app.viewport);
        assert_eq!(app.row_calls.len(), app.viewport);
        assert_eq!(app.row_code.len(), app.viewport);
        assert!(
            app.row_links
                .iter()
                .flatten()
                .any(|hit| hit.url == "https://example.com/target")
        );

        app.scroll_by(-1000);
        let frame = render(&mut app, 50, 10);
        assert!(frame.contains("old row 0"), "{frame}");
        assert!(!frame.contains("visible link"), "{frame}");
        assert_eq!(app.row_links.len(), app.viewport);
        assert!(app.row_links.iter().all(|links| links.is_empty()));
    }

    #[test]
    fn tail_mutation_preserves_cached_history() {
        let mut app = App::new(
            PathBuf::from("/tmp/kit"),
            "openai-subscription".into(),
            "gpt-5.4".into(),
            "0:0".into(),
        );
        for index in 0..99 {
            app.blocks.push(Block::Agent(format!("history {index}")));
        }
        app.apply(Update::test_text("history 99".into()));
        refresh_transcript_cache(&mut app, 12);
        let history_rows = app.transcript_cache[0].as_ref().unwrap().rows.as_ptr();
        let history_revision = app.transcript_cache[0].as_ref().unwrap().revision;
        let tail_revision = app.transcript_cache[99].as_ref().unwrap().revision;

        app.apply(Update::test_text(" changed".into()));
        refresh_transcript_cache(&mut app, 12);

        let history = app.transcript_cache[0].as_ref().unwrap();
        assert_eq!(history.rows.as_ptr(), history_rows);
        assert_eq!(history.revision, history_revision);
        assert_ne!(
            app.transcript_cache[99].as_ref().unwrap().revision,
            tail_revision
        );
        let tail = app.transcript_cache[99].as_ref().unwrap();
        let text = tail
            .rows
            .iter()
            .map(|row| line_text(&row.0))
            .collect::<String>();
        assert!(text.contains("history 99"), "{text}");
        assert!(text.contains("changed"), "{text}");
    }

    #[test]
    fn user_messages_have_bold_text_and_an_accent_rule_without_selection_fill() {
        use crate::{app::Selection, theme};
        use ratatui::style::{Color, Modifier};

        for width in [16, 48, 84] {
            let mut app = App::new(
                PathBuf::from("/tmp"),
                "provider".into(),
                "model".into(),
                "a2a".into(),
            );
            app.blocks.push(Block::User(UserMessage {
                text: "A longer prompt with 界\n\n[link](https://example.com)".into(),
                images: Vec::new(),
            }));
            let mut terminal = Terminal::new(TestBackend::new(width, 24)).unwrap();
            let mut images = ImageRuntime::with_picker(Picker::halfblocks());
            terminal
                .draw(|frame| draw(frame, &mut app, &mut images))
                .unwrap();
            let buffer = terminal.backend().buffer();
            let rule_y = (app.transcript_top as u16..24)
                .find(|&y| {
                    buffer[(1, y)].symbol() == ratatui::symbols::border::ROUNDED.horizontal_bottom
                })
                .unwrap();
            for x in 1..1 + app.transcript_width as u16 {
                let cell = &buffer[(x, rule_y)];
                assert_eq!(
                    cell.symbol(),
                    ratatui::symbols::border::ROUNDED.horizontal_bottom
                );
                assert_eq!(cell.fg, theme::accent_color());
                assert_eq!(cell.bg, Color::Reset);
            }
            let caret = &buffer[(1, app.transcript_top as u16)];
            assert_eq!(caret.symbol(), "›");
            assert_eq!(caret.fg, theme::accent_color());
            assert!(caret.modifier.contains(Modifier::BOLD));
            let prompt = &buffer[(3, app.transcript_top as u16)];
            assert!(prompt.modifier.contains(Modifier::BOLD));
            assert_eq!(prompt.bg, Color::Reset);
            assert!(
                app.row_links
                    .iter()
                    .flatten()
                    .any(|hit| hit.url == "https://example.com")
            );
            app.selection = Some(Selection {
                anchor: (0, 0),
                head: (app.total_lines - 1, app.transcript_width - 1),
            });
            let copied = app.selection_text().unwrap();
            assert!(copied.contains("link"));
            assert!(!copied.contains('─'));
        }
    }

    #[test]
    fn user_rule_does_not_add_a_line_break_when_copying_across_messages() {
        use crate::app::Selection;

        for width in [4, 40] {
            for (text, expected) in [("hi", "› hi\n\nok"), ("hi\n", "› hi\n\n\nok")] {
                let mut app = App::new(
                    PathBuf::from("/tmp"),
                    "provider".into(),
                    "model".into(),
                    "a2a".into(),
                );
                app.blocks.push(Block::User(UserMessage {
                    text: text.into(),
                    images: Vec::new(),
                }));
                app.blocks.push(Block::Agent("ok".into()));
                let mut images = ImageRuntime::with_picker(Picker::halfblocks());
                refresh_transcript_cache_with_images(&mut app, &mut images, width);
                app.selection = Some(Selection {
                    anchor: (0, 0),
                    head: (
                        app.transcript_prefixes.last().copied().unwrap() - 1,
                        width - 1,
                    ),
                });
                assert_eq!(app.selection_text().as_deref(), Some(expected));
            }
        }
    }

    #[test]
    fn user_attachment_links_remain_clickable() {
        let lines = [user_line(
            "inspect [Image #1](file:///tmp/image_(1).png)",
            true,
        )];
        let spans = lines[0].linked_spans_cloned();
        let links = spans
            .iter()
            .filter_map(|span| span.url.as_deref())
            .collect::<Vec<_>>();
        assert_eq!(links, ["file:///tmp/image_(1).png"]);
        let displayed = spans
            .iter()
            .map(|span| span.span.content.as_ref())
            .collect::<String>();
        assert_eq!(displayed, "› inspect Image #1");
    }

    #[test]
    fn user_image_placeholders_preserve_explicit_text_newlines() {
        let image = UserImage::new("AQID".into(), "image/png".into(), 1).unwrap();
        let message = UserMessage {
            text: "before\n[Image #1](file:///tmp/image.png)\n\nafter\n".into(),
            images: vec![image],
        };

        let rows = user_block_rows(&message, 40);

        assert_eq!(
            rows.iter().map(|row| line_text(&row.0)).collect::<Vec<_>>(),
            ["› before", "  Image #1", "  ", "  after", "  ", ""]
        );
        assert_eq!(rows[1].2.len(), 1);
        assert_eq!(rows[1].2[0].url, "file:///tmp/image.png");
    }

    #[test]
    fn tool_images_render_with_shared_runtime_and_text_fallback() {
        let mut png = std::io::Cursor::new(Vec::new());
        image::DynamicImage::new_rgb8(4, 2)
            .write_to(&mut png, image::ImageFormat::Png)
            .unwrap();
        let source = UserImage::new(
            base64::engine::general_purpose::STANDARD.encode(png.into_inner()),
            "image/png".into(),
            0,
        )
        .unwrap();
        let mut app = App::new(
            PathBuf::from("/tmp"),
            "provider".into(),
            "model".into(),
            "a2a".into(),
        );
        app.apply(Update::ToolPatched {
            id: "tool".into(),
            title: Some("compose".into()),
            kind: None,
            status: None,
            script: None,
            output: Some(vec!["[Image]".into()]),
            images: Some(vec![source]),
            append_output: false,
            intent: None,
            backgrounded: false,
        });
        let mut images = ImageRuntime::with_picker(Picker::halfblocks());
        refresh_transcript_cache_with_images(&mut app, &mut images, 40);
        assert_eq!(app.transcript_cache[0].as_ref().unwrap().images.len(), 1);
        assert_eq!(images.cached_entries(), 0);
        let mut terminal = Terminal::new(TestBackend::new(60, 40)).unwrap();
        terminal
            .draw(|frame| draw(frame, &mut app, &mut images))
            .unwrap();
        assert_eq!(images.cached_entries(), 0);
        wait_for_image_decode(&mut images);
        terminal
            .draw(|frame| draw(frame, &mut app, &mut images))
            .unwrap();
        assert_eq!(images.cached_entries(), 1);
        assert!(buffer_contains_black_image_cell(
            terminal.backend().buffer()
        ));

        let mut disabled = ImageRuntime::disabled();
        terminal
            .draw(|frame| draw(frame, &mut app, &mut disabled))
            .unwrap();
        let cached = app.transcript_cache[0].as_ref().unwrap();
        assert!(cached.images.is_empty());
        assert!(
            cached
                .rows
                .iter()
                .any(|row| line_text(&row.0).contains("[Image: image/png]"))
        );
        if let Block::Tool(call) = &mut app.blocks[0] {
            call.expanded = false;
        }
        let (_, placements) = super::transcript_block_rows(&app, 0, 40, true);
        assert!(placements.is_empty());
    }

    #[test]
    fn user_images_remain_clickable_placeholders_with_image_runtime() {
        let mut png = std::io::Cursor::new(Vec::new());
        image::DynamicImage::new_rgb8(400, 200)
            .write_to(&mut png, image::ImageFormat::Png)
            .unwrap();
        let source = UserImage::new(
            base64::engine::general_purpose::STANDARD.encode(png.into_inner()),
            "image/png".into(),
            0,
        )
        .unwrap();
        let mut app = App::new(
            PathBuf::from("/tmp/kit"),
            "openai-subscription".into(),
            "gpt-5.4".into(),
            "0:0".into(),
        );
        app.blocks.push(Block::User(UserMessage {
            text: "[Image #1](file:///tmp/image.png)".into(),
            images: vec![source],
        }));
        let mut images = crate::image::ImageRuntime::with_picker(Picker::halfblocks());

        for width in [12, 40] {
            refresh_transcript_cache_with_images(&mut app, &mut images, width);
            let cached = app.transcript_cache[0].as_ref().unwrap();
            assert!(cached.images.is_empty());
            assert_eq!(cached.rows.len(), 2);
            assert_eq!(line_text(&cached.rows[0].0), "› Image #1");
            assert_eq!(cached.rows[0].2.len(), 1);
            assert_eq!(cached.rows[0].2[0].url, "file:///tmp/image.png");
            assert_eq!(app.transcript_prefixes.last().copied(), Some(2));
        }

        let mut terminal = Terminal::new(TestBackend::new(40, 20)).unwrap();
        terminal
            .draw(|frame| draw(frame, &mut app, &mut images))
            .unwrap();
        assert!(!images.pending(), "user images must not queue decoding");
        assert_eq!(images.cached_entries(), 0);
        assert!(!buffer_contains_black_image_cell(
            terminal.backend().buffer()
        ));
        assert!(
            app.row_links
                .iter()
                .flatten()
                .any(|hit| hit.url == "file:///tmp/image.png")
        );
    }

    #[tokio::test]
    async fn uri_less_user_images_translate_to_local_placeholder_links_without_preview_gaps() {
        use crate::{
            BackgroundCompletion, QueuedUpdate, spawn_background_workers, user_message_of,
        };
        use agent_client_protocol::v2::schema::{ContentBlock, ImageContent, TextContent};

        let mut png = std::io::Cursor::new(Vec::new());
        image::DynamicImage::new_rgb8(2, 1)
            .write_to(&mut png, image::ImageFormat::Png)
            .unwrap();
        let bytes = png.into_inner();
        let encoded = base64::engine::general_purpose::STANDARD.encode(&bytes);
        let (completed, mut completions) = tokio::sync::mpsc::channel(1);
        let workers = spawn_background_workers(completed).unwrap();

        // Full replay messages and replay chunks share this translation path.
        for append in [false, true] {
            for payload in [encoded.as_str(), "invalid base64"] {
                let (text, sources) = user_message_of(vec![
                    ContentBlock::Text(TextContent::new("before")),
                    ContentBlock::Image(ImageContent::new(payload, "image/png")),
                    ContentBlock::Text(TextContent::new("after")),
                ]);
                assert_eq!(text, "before\n[Image #1]\nafter");
                assert!(
                    workers
                        .try_update(QueuedUpdate {
                            generation: None,
                            update: crate::app::Update::UserMessage {
                                id: "replayed".into(),
                                text,
                                images: sources,
                                append,
                            },
                        })
                        .is_ok()
                );
                let BackgroundCompletion::Update {
                    queued,
                    images: prepared,
                } = completions.recv().await.unwrap()
                else {
                    panic!("expected update")
                };
                let mut app = App::new(
                    PathBuf::from("/tmp/kit"),
                    "openai-subscription".into(),
                    "gpt-5.4".into(),
                    "0:0".into(),
                );
                app.apply_materialized(queued.update, prepared);
                let mut images = crate::image::ImageRuntime::with_picker(Picker::halfblocks());
                for width in [12, 40] {
                    refresh_transcript_cache_with_images(&mut app, &mut images, width);
                    let cached = app.transcript_cache[0].as_ref().unwrap();
                    assert!(cached.images.is_empty());
                    assert_eq!(cached.rows.len(), 4);
                    assert_eq!(app.transcript_prefixes.last().copied(), Some(4));
                }
                let cached = app.transcript_cache[0].as_ref().unwrap();
                let links = &cached.rows[1].2;
                if payload == encoded {
                    assert_eq!(line_text(&cached.rows[1].0), "  Image #1");
                    assert_eq!(links.len(), 1);
                    let path = url::Url::parse(&links[0].url)
                        .unwrap()
                        .to_file_path()
                        .unwrap();
                    assert_eq!(std::fs::read(&path).unwrap(), bytes);
                    app.start_session("replacement".into());
                    assert!(!path.exists(), "session switch must release the local file");
                } else {
                    assert_eq!(links.len(), 1);
                    assert!(
                        links[0].url.starts_with("kit-image:"),
                        "invalid data must not create a dead native file link"
                    );
                    let Block::User(message) = &app.blocks[0] else {
                        panic!("expected user");
                    };
                    assert!(
                        workers
                            .try_update(QueuedUpdate {
                                generation: None,
                                update: crate::app::Update::OpenUserImage(
                                    message.images[0].clone()
                                ),
                            })
                            .is_ok()
                    );
                    let BackgroundCompletion::Update { queued, images } =
                        completions.recv().await.unwrap()
                    else {
                        panic!("expected open completion");
                    };
                    assert!(
                        images.is_empty(),
                        "invalid data must not create a temporary file"
                    );
                    app.apply_materialized(queued.update, images);
                    assert_eq!(app.toast_text(), Some("image could not be opened"));
                }
                assert!(!images.pending());
                assert_eq!(images.cached_entries(), 0);
            }
        }
    }

    #[test]
    fn transcript_width_change_rebuilds_cached_rows() {
        let mut app = App::new(
            PathBuf::from("/tmp/kit"),
            "openai-subscription".into(),
            "gpt-5.4".into(),
            "0:0".into(),
        );
        app.blocks
            .push(Block::Agent("alpha beta gamma delta epsilon".into()));
        refresh_transcript_cache(&mut app, 12);
        let narrow_rows = app.transcript_cache[0].as_ref().unwrap().rows.len();
        refresh_transcript_cache(&mut app, 40);
        assert_eq!(app.transcript_cache_width, 40);
        assert!(app.transcript_cache[0].as_ref().unwrap().rows.len() < narrow_rows);
    }

    #[test]
    fn resize_skips_unwrapped_blocks_and_rewraps_syntax_highlighted_blocks_identically() {
        let mut app = App::new(
            PathBuf::from("/tmp/kit"),
            "openai-subscription".into(),
            "gpt-5.4".into(),
            "0:0".into(),
        );
        let short_agent = "short reply";
        let code_agent = concat!(
            "Here is a longer explanation paragraph that will wrap across narrow widths.\n\n",
            "```rust\n",
            "fn demo(x: usize) -> usize {\n",
            "\tlet result = x + 1;\n",
            "\tresult * 2\n",
            "}\n",
            "```\n"
        );
        app.blocks.push(Block::User(UserMessage {
            text: "short question".into(),
            images: Vec::new(),
        }));
        app.blocks.push(Block::Agent(short_agent.into()));
        app.blocks.push(Block::Agent(code_agent.into()));

        refresh_transcript_cache(&mut app, 80);
        let user_ptr = app.transcript_cache[0].as_ref().unwrap().rows.as_ptr();
        let short_ptr = app.transcript_cache[1].as_ref().unwrap().rows.as_ptr();
        assert!(
            app.transcript_cache[2]
                .as_ref()
                .unwrap()
                .rewrap_lines
                .is_some(),
            "completed syntax-highlighted block should retain unwrapped lines for resize"
        );
        assert!(app.rewrap_cached_lines > 0);

        for width in [40, 100, 24, 80] {
            refresh_transcript_cache(&mut app, width);
            // Non-wrapping blocks stay untouched at widths >= their widest line.
            if width >= 40 {
                assert_eq!(
                    app.transcript_cache[0].as_ref().unwrap().rows.as_ptr(),
                    user_ptr
                );
                assert_eq!(
                    app.transcript_cache[1].as_ref().unwrap().rows.as_ptr(),
                    short_ptr
                );
            }
            let expected = super::agent_block_rows(code_agent, 2, width, false).0;
            let actual = &app.transcript_cache[2].as_ref().unwrap().rows;
            let project = |rows: &[super::CachedTranscriptRow]| {
                rows.iter()
                    .map(|(line, (tool, hit, src), links, sep)| {
                        (
                            line.clone(),
                            tool.clone(),
                            hit.as_ref().map(|h| (h.block, h.range.clone())),
                            *src,
                            links.clone(),
                            sep.clone(),
                        )
                    })
                    .collect::<Vec<_>>()
            };
            assert_eq!(
                project(actual),
                project(&expected),
                "rewrapped rows diverged at width {width}"
            );
        }
    }

    #[test]
    fn streamed_code_fence_retains_rewrap_lines_for_first_resize() {
        let mut app = App::new(
            PathBuf::from("/tmp/kit"),
            "openai-subscription".into(),
            "gpt-5.4".into(),
            "0:0".into(),
        );
        app.apply(Update::AgentMessage {
            id: "stream-code".into(),
            text: "```rust\nlet answer = 42;\n".into(),
            append: true,
        });
        refresh_transcript_cache(&mut app, 80);
        assert!(app.transcript_cache[0].as_ref().unwrap().has_open_fence);

        app.apply(Update::AgentMessage {
            id: "stream-code".into(),
            text: "```\nA trailing prose line long enough to wrap at narrow widths.\n".into(),
            append: true,
        });
        refresh_transcript_cache(&mut app, 80);
        let cached = app.transcript_cache[0].as_ref().unwrap();
        assert!(!cached.has_open_fence);
        assert!(cached.rewrap_lines.is_some());

        refresh_transcript_cache(&mut app, 24);
        let full_text = match &app.blocks[0] {
            Block::Agent(text) => text.as_str(),
            _ => unreachable!(),
        };
        let expected = super::agent_block_rows(full_text, 0, 24, false).0;
        let actual = &app.transcript_cache[0].as_ref().unwrap().rows;
        assert_transcript_rows_equal(actual, &expected);
    }

    #[test]
    fn resize_preserves_code_copy_ranges_when_streamed_fence_closes_without_trailing_newline() {
        let mut app = App::new(
            PathBuf::from("/tmp/kit"),
            "openai-subscription".into(),
            "gpt-5.4".into(),
            "0:0".into(),
        );
        let first_line = format!("// {}", "x".repeat(100));
        app.apply(Update::AgentMessage {
            id: "no-trailing-nl".into(),
            text: format!("```rust\n{first_line}\n"),
            append: true,
        });
        refresh_transcript_cache(&mut app, 120);

        // Close the fence without a trailing newline so the closing delimiter
        // remains outside the frozen stable prefix.
        app.apply(Update::AgentMessage {
            id: "no-trailing-nl".into(),
            text: "let answer = 42;\n```".into(),
            append: true,
        });
        refresh_transcript_cache(&mut app, 120);
        refresh_transcript_cache(&mut app, 20);

        let full_text = match &app.blocks[0] {
            Block::Agent(text) => text.as_str(),
            _ => unreachable!(),
        };
        let expected_snippet = format!("{first_line}\nlet answer = 42;");
        let cached = app.transcript_cache[0].as_ref().unwrap();
        let mut checked = 0;
        for row_index in 0..cached.rows.len() {
            if let Some(hit) = cached.resolved_code_hit(row_index) {
                assert_eq!(&full_text[hit.range], expected_snippet);
                checked += 1;
            }
        }
        assert!(
            checked > 4,
            "expected wrapped code rows to carry resolved copy hits"
        );
    }

    #[test]
    fn rewrap_cache_enforces_byte_budget() {
        let mut app = App::new(
            PathBuf::from("/tmp/kit"),
            "openai-subscription".into(),
            "gpt-5.4".into(),
            "0:0".into(),
        );
        let huge = format!(
            "```rust\nlet x = 1;\n```\n{}",
            "x".repeat(super::MAX_REWRAP_CACHED_BYTES + 1024)
        );
        app.blocks.push(Block::Agent(huge));
        refresh_transcript_cache(&mut app, 80);
        assert!(
            app.transcript_cache[0]
                .as_ref()
                .unwrap()
                .rewrap_lines
                .is_none()
        );
        assert_eq!(app.rewrap_cached_bytes, 0);
    }

    #[test]
    fn image_like_code_retains_rewrap_lines_on_image_capable_terminals() {
        let mut app = App::new(
            PathBuf::from("/tmp/kit"),
            "openai-subscription".into(),
            "gpt-5.4".into(),
            "0:0".into(),
        );
        app.blocks
            .push(Block::Agent("```rust\n#![allow(dead_code)]\n```\n".into()));
        let mut images = ImageRuntime::with_picker(ratatui_image::picker::Picker::halfblocks());
        refresh_transcript_cache_with_images(&mut app, &mut images, 80);
        let cached = app.transcript_cache[0].as_ref().unwrap();
        assert!(cached.images.is_empty());
        assert!(cached.rewrap_lines.is_some());
    }

    #[test]
    fn restores_the_compact_prompt_after_the_first_submission() {
        let mut app = sample();
        let frame = render(&mut app, 90, 24);
        let rows = frame.lines().collect::<Vec<_>>();
        let input = rows
            .iter()
            .position(|row| row.starts_with("│› message kit…"))
            .expect("prompt input");

        assert!(rows[input - 1].starts_with('╭'));
        assert!(rows[input + 1].starts_with('╰'));
        assert!(!frame.contains('▜'));
    }

    #[test]
    fn clear_session_keeps_an_empty_conversation_and_new_restores_welcome() {
        let mut app = App::new(
            PathBuf::from("/tmp/kit"),
            "openai-subscription".into(),
            "gpt-5.4".into(),
            "0:0".into(),
        );
        app.start_session("old-session".into());
        app.blocks.push(Block::Agent("old conversation".into()));
        assert!(render(&mut app, 90, 24).contains("old conversation"));

        app.begin_session(super::super::app::SessionPresentation::Conversation);
        assert!(app.session_id.is_none());
        assert!(app.blocks.is_empty());
        for (width, height) in [(90, 24), (120, 40), (40, 12)] {
            let frame = render(&mut app, width, height);
            assert!(!frame.contains("old conversation"));
            assert!(!frame.contains("by Speakeasy"));
            assert!(
                frame
                    .lines()
                    .position(|line| line.contains("message kit"))
                    .unwrap()
                    > usize::from(height / 2),
                "composer should stay at the bottom"
            );
        }

        for presentation in [
            super::super::app::SessionPresentation::Conversation,
            super::super::app::SessionPresentation::Welcome,
        ] {
            app.begin_session(presentation);
            let pending = render(&mut app, 100, 32);
            assert!(pending.contains("Loading model"));
            assert!(!pending.contains("openai-subscription"));
            assert!(!pending.contains("gpt-5.4"));
        }
        app.session_setup = Some(super::super::app::SessionSetup::Failed);
        assert!(render(&mut app, 100, 32).contains("Not sent · ^y copy draft"));
        app.start_session("new-session".into());
        assert!(app.blocks.is_empty());
        assert!(render(&mut app, 90, 24).contains("by Speakeasy"));
    }

    #[test]
    fn shows_the_welcome_screen_before_the_first_prompt() {
        let mut app = App::new(
            PathBuf::from("/tmp/kit"),
            "openai-subscription".into(),
            "gpt-5.4".into(),
            "0:0".into(),
        );
        let frame = render(&mut app, 90, 24);
        println!("{frame}");
        assert!(frame.contains("█▀▄ █  █▄  by Speakeasy"));
        assert!(!frame.contains("╭──────────────╮"));
        assert!(frame.contains("openai-subscription  ·  gpt-5.4  ·  effort default"));
        assert!(frame.contains(
            "▜                                                                                    ▛"
        ));
        assert!(frame.lines().any(|line| line.trim() == "▔".repeat(86)));
        assert!(frame.contains(" ready"));
        assert!(
            frame.contains("⏎ send   ⇧⏎ newline   ^r agents   ^t reasoning   ^l log   ^c quit")
        );
        assert!(frame.contains("message kit"));
    }

    mod canonical_group_tests {
        use super::super::*;
        use crate::{app::Update, translate_for_session};
        use agent_client_protocol::v2::schema::{
            self as wire, SessionUpdate, UpdateSessionNotification,
        };
        use serde_json::json;

        fn app() -> App {
            App::new(
                std::path::PathBuf::from("/tmp"),
                "provider".into(),
                "model".into(),
                "a2a".into(),
            )
        }
        fn patch(app: &mut App, value: serde_json::Value) {
            let patch: wire::ToolCallUpdate = serde_json::from_value(value).unwrap();
            for update in translate_for_session(
                UpdateSessionNotification::new("session", SessionUpdate::ToolCallUpdate(patch)),
                "session",
            ) {
                app.apply(update);
            }
        }
        fn text(rows: &[CachedTranscriptRow]) -> String {
            rows.iter()
                .map(|row| {
                    row.0
                        .spans
                        .iter()
                        .map(|span| span.content.as_ref())
                        .collect::<String>()
                })
                .collect::<Vec<_>>()
                .join("\n")
        }
        fn refresh(app: &mut App) {
            refresh_transcript_cache_with_images(app, &mut ImageRuntime::disabled(), 100);
        }

        #[test]
        fn canonical_first_child_restores_implicit_expansion_but_not_explicit_collapse() {
            for explicitly_collapsed in [false, true] {
                let mut app = app();
                patch(&mut app, json!({"toolCallId":"root", "title":"compose"}));
                if explicitly_collapsed {
                    app.toggle_output("root");
                }
                // Exercise wire translation and its ordered ToolPatched / ToolParent
                // updates, including creation of the previously unseen child.
                patch(
                    &mut app,
                    json!({"toolCallId":"child", "title":"first canonical child", "_meta":{"kit/parentToolCallId":"root"}}),
                );
                refresh(&mut app);
                let root = &app.transcript_cache[0].as_ref().unwrap().rows;
                assert_eq!(
                    text(root).contains("first canonical child"),
                    !explicitly_collapsed
                );
                assert!(app.transcript_cache[1].as_ref().unwrap().rows.is_empty());
                assert!(app.transcript_call_is_focused(if explicitly_collapsed { 0 } else { 1 }));
                let Block::Tool(call) = &app.blocks[0] else {
                    panic!("root")
                };
                assert_eq!(call.expanded, !explicitly_collapsed);
                assert_eq!(call.expansion_explicit, explicitly_collapsed);
                if explicitly_collapsed {
                    app.toggle_output("root");
                    refresh(&mut app);
                    assert!(
                        text(&app.transcript_cache[0].as_ref().unwrap().rows)
                            .contains("first canonical child")
                    );
                }
            }
        }

        #[test]
        fn canonical_rows_attach_late_preserve_tags_images_and_absent_metadata() {
            let mut app = app();
            patch(
                &mut app,
                json!({"toolCallId":"child", "title":"unique-child", "_meta":{"kit/parentToolCallId":"root"}}),
            );
            refresh(&mut app);
            assert!(text(&app.transcript_cache[0].as_ref().unwrap().rows).contains("unique-child"));
            patch(
                &mut app,
                json!({"toolCallId":"unrelated", "title":"other-compose"}),
            );
            patch(&mut app, json!({"toolCallId":"root", "title":"compose"}));
            app.toggle_output("child");
            app.apply(Update::ToolPatched {
                id: "child".into(),
                title: None,
                kind: None,
                status: None,
                script: None,
                output: Some(vec!["live content".into()]),
                images: Some(vec![
                    crate::app::UserImage::new("AQID".into(), "image/png".into(), 0).unwrap(),
                ]),
                append_output: false,
                intent: None,
                backgrounded: false,
            });
            refresh(&mut app);
            assert!(app.transcript_cache[0].as_ref().unwrap().rows.is_empty());
            assert_eq!(app.transcript_prefixes[0], app.transcript_prefixes[1]);
            let root = &app.transcript_cache[2].as_ref().unwrap().rows;
            assert!(text(root).contains("unique-child"));
            assert!(text(root).contains("live content"));
            assert!(root.iter().any(|row| row.1.0.as_deref() == Some("child")));
            let (_, images) = transcript_block_rows(&app, 2, 100, true);
            assert_eq!(images.len(), 1);
            assert_eq!(images[0].block, Some(0));
            patch(
                &mut app,
                json!({"toolCallId":"child", "status":"completed", "_meta":{"unrelated":true}}),
            );
            assert_eq!(app.tool_owners.get(&0), Some(&2));
            patch(
                &mut app,
                json!({"toolCallId":"child", "rawOutput":"late content"}),
            );
            refresh(&mut app);
            assert!(text(&app.transcript_cache[2].as_ref().unwrap().rows).contains("late content"));
            app.toggle_output("root");
            refresh(&mut app);
            assert!(
                !text(&app.transcript_cache[2].as_ref().unwrap().rows).contains("unique-child")
            );
            patch(&mut app, json!({"toolCallId":"child", "_meta":null}));
            refresh(&mut app);
            assert!(text(&app.transcript_cache[0].as_ref().unwrap().rows).contains("unique-child"));
        }

        #[test]
        fn canonical_completed_owner_refreshes_for_running_child_and_pages_before_rows() {
            let mut app = app();
            patch(&mut app, json!({"toolCallId":"root", "title":"compose"}));
            for i in 0..70 {
                patch(
                    &mut app,
                    json!({"toolCallId":format!("child-{i}"), "title":format!("unique-{i:03}"), "_meta":{"kit/parentToolCallId":"root"}}),
                );
            }
            patch(&mut app, json!({"toolCallId":"root", "status":"completed"}));
            app.toggle_output("root");
            refresh(&mut app);
            let root = &app.transcript_cache[0].as_ref().unwrap().rows;
            assert!(text(root).contains("unique-069"));
            assert!(!text(root).contains("unique-000"));
            // Expanding the canonical child dirties its displayed owner even after
            // that owner is terminal; late output still remains on the same card.
            app.toggle_output("child-69");
            patch(
                &mut app,
                json!({"toolCallId":"child-69", "rawOutput":"still running"}),
            );
            refresh(&mut app);
            assert!(
                text(&app.transcript_cache[0].as_ref().unwrap().rows).contains("still running")
            );
            app.tick();
            refresh(&mut app);
            assert!(
                text(&app.transcript_cache[0].as_ref().unwrap().rows).contains("still running")
            );
            let (children, _, _) = app.child_window(0);
            assert_eq!(children.len(), 6);
            for entry in &app.transcript_cache[1..app.blocks.len()] {
                assert!(entry.as_ref().unwrap().rows.is_empty());
            }
        }

        #[test]
        fn canonical_selection_separates_children_but_rejoins_wrapped_source_lines() {
            use crate::app::Selection;
            for (width, titles) in [
                (100, ["first-child", "second-child"]),
                (
                    24,
                    [
                        "first child with a genuinely wrapped long title",
                        "second child with another genuinely wrapped long title",
                    ],
                ),
            ] {
                let mut app = app();
                patch(&mut app, json!({"toolCallId":"root", "title":"compose"}));
                for (id, title) in ["first", "second"].into_iter().zip(titles) {
                    patch(
                        &mut app,
                        json!({"toolCallId":id, "title":title, "_meta":{"kit/parentToolCallId":"root"}}),
                    );
                }
                refresh_transcript_cache_with_images(
                    &mut app,
                    &mut ImageRuntime::disabled(),
                    width,
                );
                let rows = &app.transcript_cache[0].as_ref().unwrap().rows;
                let selected: Vec<_> = rows
                    .iter()
                    .enumerate()
                    .filter_map(|(i, row)| {
                        matches!(row.1.0.as_deref(), Some("first" | "second")).then_some(i)
                    })
                    .collect();
                if width == 24 {
                    assert!(selected.len() > 2, "exercise actual row wrapping");
                }
                app.selection = Some(Selection {
                    anchor: (selected[0], 0),
                    head: (*selected.last().unwrap(), width - 1),
                });
                let copied = app.selection_text().unwrap();
                let lines: Vec<_> = copied.lines().collect();
                assert_eq!(
                    lines.len(),
                    2,
                    "distinct canonical source headers: {copied}"
                );
                assert!(
                    lines[0].contains(titles[0]),
                    "first header rejoins: {copied}"
                );
                assert!(
                    lines[1].contains(titles[1]),
                    "second header rejoins: {copied}"
                );
            }
        }

        #[test]
        fn canonical_terminal_reference_keeps_parallel_raw_output() {
            let mut app = app();
            patch(
                &mut app,
                json!({"toolCallId":"child", "title":"shell", "content":[{"type":"terminal","terminalId":"terminal"}], "rawOutput":"useful terminal result"}),
            );
            let Block::Tool(call) = &app.blocks[0] else {
                panic!("tool")
            };
            assert_eq!(call.output, ["useful terminal result"]);
            patch(&mut app, json!({"toolCallId":"child", "content":[]}));
            let Block::Tool(call) = &app.blocks[0] else {
                panic!("tool")
            };
            assert!(call.output.is_empty());
        }

        #[test]
        fn canonical_foreign_session_metadata_is_not_applied() {
            let patch: wire::ToolCallUpdate = serde_json::from_value(
                json!({"toolCallId":"child", "_meta":{"kit/parentToolCallId":"root"}}),
            )
            .unwrap();
            assert!(
                translate_for_session(
                    UpdateSessionNotification::new("other", SessionUpdate::ToolCallUpdate(patch)),
                    "session"
                )
                .is_empty()
            );
        }

        #[test]
        fn replacement_reflow_clears_stale_transcript_selection() {
            let mut app = app();
            app.apply(Update::AgentMessage {
                id: "m1".into(),
                text: "short first\n".into(),
                append: false,
            });
            app.apply(Update::AgentMessage {
                id: "m2".into(),
                text: "second message".into(),
                append: false,
            });
            refresh_transcript_cache_with_images(&mut app, &mut ImageRuntime::disabled(), 40);
            app.selection = Some(crate::app::Selection {
                anchor: (2, 0),
                head: (2, 5),
            });
            app.apply(Update::AgentMessage {
                id: "m1".into(),
                text: "replaced line one\nreplaced line two\nreplaced line three\n".into(),
                append: false,
            });
            refresh_transcript_cache_with_images(&mut app, &mut ImageRuntime::disabled(), 40);
            assert!(
                app.selection.is_none(),
                "reflowing replacement above a selection must clear stale coordinates"
            );
        }

        #[test]
        fn viewport_eviction_bounds_cached_rows_while_preserving_scroll_and_selection() {
            use crate::app::{MAX_CACHED_TRANSCRIPT_ROWS, Selection};
            use kit_core::events::SubagentStatus;
            let mut app = app();
            app.viewport = 40;
            app.follow = true;
            // Build enough multi-line blocks to exceed MAX_CACHED_TRANSCRIPT_ROWS.
            for index in 0..300 {
                let mut text = String::new();
                for line in 0..20 {
                    text.push_str(&format!("block-{index:03} line-{line:02}\n"));
                }
                app.apply(Update::AgentMessage {
                    id: format!("m-{index}"),
                    text,
                    append: false,
                });
            }
            let mut images = ImageRuntime::disabled();
            refresh_transcript_cache_with_images(&mut app, &mut images, 80);

            let total_before_scroll = *app.transcript_prefixes.last().unwrap();
            assert!(total_before_scroll > MAX_CACHED_TRANSCRIPT_ROWS);
            assert!(
                app.cached_transcript_rows <= MAX_CACHED_TRANSCRIPT_ROWS,
                "distant blocks should be evicted under row budget (got {})",
                app.cached_transcript_rows
            );
            assert!(
                app.transcript_cache[0]
                    .as_ref()
                    .is_some_and(|cached| cached.evicted && cached.row_count > 0),
                "top block should be evicted while retaining its measured height"
            );
            assert!(
                app.transcript_cache[299]
                    .as_ref()
                    .is_some_and(|cached| !cached.evicted && !cached.rows.is_empty()),
                "visible bottom block must stay materialized"
            );

            // Scroll to the top: block 0 re-materializes with exact geometry.
            app.follow = false;
            app.scroll = 0;
            refresh_transcript_cache_with_images(&mut app, &mut images, 80);
            assert_eq!(
                *app.transcript_prefixes.last().unwrap(),
                total_before_scroll,
                "re-materializing evicted blocks must not shift transcript_prefixes"
            );
            assert!(
                app.transcript_cache[0]
                    .as_ref()
                    .is_some_and(|cached| !cached.evicted && !cached.rows.is_empty()),
                "visible top block must re-materialize on scroll"
            );
            assert!(
                app.cached_transcript_rows <= MAX_CACHED_TRANSCRIPT_ROWS,
                "scrolling to the top should evict distant bottom blocks"
            );

            // A selection on block 0 pins it against eviction when scrolling back down.
            app.selection = Some(Selection {
                anchor: (0, 0),
                head: (0, 15),
            });
            app.follow = true;
            refresh_transcript_cache_with_images(&mut app, &mut images, 80);
            assert!(
                app.selection.is_some(),
                "scrolling without reflow must preserve selection"
            );
            assert!(
                app.transcript_cache[0]
                    .as_ref()
                    .is_some_and(|cached| !cached.evicted),
                "selected block must remain pinned while selection is active"
            );
            assert!(
                app.selection_text()
                    .as_deref()
                    .is_some_and(|copied| copied.contains("block-000")),
                "selection copy must still read pinned block text"
            );

            // Leaving a focused child view evicts its rendered rows while keeping its blocks.
            app.apply(Update::Runtime(
                kit_core::events::RuntimeEvent::SubagentStateChanged {
                    id: "child-1".into(),
                    name: "child".into(),
                    status: SubagentStatus::Working,
                    outcome: None,
                    generation: 1,
                    task: "task".into(),
                    parent_id: None,
                    parent_name: None,
                    harness: "kit".into(),
                    vendor: kit_core::events::HarnessVendor::Kit,
                    model: None,
                    created_at_unix_ms: 1,
                    generation_started_at_unix_ms: 1,
                    generation_finished_at_unix_ms: None,
                },
            ));
            app.focus_child("child-1".into());
            {
                let child = app.child_views.get_mut("child-1").unwrap();
                child.app.apply(Update::AgentMessage {
                    id: "cm1".into(),
                    text: "child line one\nchild line two\n".into(),
                    append: false,
                });
                refresh_transcript_cache_with_images(&mut child.app, &mut images, 80);
                assert!(child.app.cached_transcript_rows > 0);
            }
            app.leave_child();
            let child = app.child_views.get("child-1").unwrap();
            assert_eq!(child.app.cached_transcript_rows, 0);
            assert_eq!(child.app.blocks.len(), 1);
            assert!(
                child.app.transcript_cache[0]
                    .as_ref()
                    .is_some_and(|cached| cached.evicted && cached.row_count > 0)
            );
        }

        #[test]
        fn tall_blocks_and_resize_stay_within_row_budget_and_materialize_post_animation() {
            use crate::app::MAX_CACHED_TRANSCRIPT_ROWS;
            let mut app = app();
            app.viewport = 40;
            app.follow = true;
            // 100 blocks of 70 rows each (7,000 rows) would overflow any fixed
            // 64-block margin; row-budgeted eviction must still cap cached rows.
            for index in 0..100 {
                let mut text = String::new();
                for line in 0..70 {
                    text.push_str(&format!(
                        "tall-{index:03} line-{line:02} with enough prose to wrap when narrowed\n"
                    ));
                }
                app.apply(Update::AgentMessage {
                    id: format!("tall-{index}"),
                    text,
                    append: false,
                });
            }
            let mut images = ImageRuntime::disabled();
            refresh_transcript_cache_with_images(&mut app, &mut images, 100);
            assert!(
                app.cached_transcript_rows <= MAX_CACHED_TRANSCRIPT_ROWS,
                "tall blocks must stay within row budget (got {})",
                app.cached_transcript_rows
            );
            assert!(
                app.transcript_cache[0]
                    .as_ref()
                    .is_some_and(|cached| cached.evicted && cached.row_count > 0)
            );

            // Narrowing the terminal updates offscreen heights without retaining
            // evicted scrollback rows while materializing the visible viewport.
            refresh_transcript_cache_with_images(&mut app, &mut images, 32);
            assert!(
                app.cached_transcript_rows <= MAX_CACHED_TRANSCRIPT_ROWS,
                "resize must not retain offscreen rebuilt rows (got {})",
                app.cached_transcript_rows
            );
            assert!(
                app.transcript_cache[0]
                    .as_ref()
                    .is_some_and(|cached| cached.evicted && cached.row_count > 70),
                "narrowed offscreen block must update row_count while remaining evicted"
            );
            assert!(
                app.transcript_cache[99]
                    .as_ref()
                    .is_some_and(|cached| !cached.evicted && !cached.rows.is_empty()),
                "visible tail block must stay materialized after resize"
            );
        }

        #[test]
        fn rainbow_line_handles_narrow_standard_and_ultra_wide_widths() {
            for symbol in ["━", "▔", "-"] {
                for width in [0, 1, 6, 80, 384, 600] {
                    let line = rainbow_line(width, symbol);
                    let rendered: String = line
                        .spans
                        .iter()
                        .map(|span| span.content.as_ref())
                        .collect();
                    assert_eq!(
                        rendered,
                        symbol.repeat(width),
                        "symbol={symbol} width={width}"
                    );
                }
            }
        }

        #[test]
        fn styled_arabic_ligature_preserves_both_graphemes_across_span_boundary() {
            use ratatui::{Terminal, backend::TestBackend};
            use std::path::PathBuf;

            let mut app = App::new(
                PathBuf::from("/workspace"),
                "anthropic".into(),
                "claude".into(),
                String::new(),
            );
            app.session_setup = None;
            app.apply(Update::AgentMessage {
                id: "arabic-1".into(),
                text: "**لا** next".into(),
                append: false,
            });
            let mut images = ImageRuntime::disabled();
            let mut terminal = Terminal::new(TestBackend::new(40, 12)).unwrap();
            terminal
                .draw(|frame| draw(frame, &mut app, &mut images))
                .unwrap();
            let buffer = terminal.backend().buffer();
            let y = app.transcript_top as u16;
            let x = app.transcript_left as u16;
            assert_eq!(buffer[(x, y)].symbol(), "ل");
            assert_eq!(buffer[(x + 1, y)].symbol(), "ا");
            assert_eq!(buffer[(x + 2, y)].symbol(), " ");
            assert_eq!(buffer[(x + 3, y)].symbol(), "n");
        }

        #[test]
        fn subagent_cost_totals_normalize_negative_zero_to_positive_zero() {
            let mut app = super::panel_app(1);
            app.apply(Update::Runtime(
                kit_core::events::RuntimeEvent::SubagentUsage {
                    id: "agent-0".into(),
                    used: 1,
                    size: 2,
                    cost: agent_client_protocol::schema::MaybeUndefined::Value(
                        agent_client_protocol::v2::schema::Cost::new(-0.0, "USD"),
                    ),
                },
            ));
            assert_eq!(
                app.subagent_cost_totals()["USD"].to_bits(),
                0.0_f64.to_bits()
            );
        }

        #[test]
        fn truncate_to_width_ascii_prefix_probe_respects_combining_marks() {
            assert_eq!(truncate_to_width("ab\u{0301}", 2), "ab\u{0301}");
            assert_eq!(truncate_to_width("abc\u{0301}", 2), "a…");
            assert_eq!(truncate_to_width("abcdef🚀", 4), "abc…");
            assert_eq!(truncate_to_width("abc", 0), "");
            assert_eq!(truncate_to_width("\u{200b}", 0), "\u{200b}");
        }

        #[test]
        fn gauge_spans_and_draw_rainbow_line_match_expected_cells() {
            for filled in 0..=10u64 {
                let spans = super::super::gauge_spans(filled, 10);
                let text: String = spans.iter().map(|s| s.content.as_ref()).collect();
                let mut expected = String::new();
                for cell in 0..10u64 {
                    if cell == 8 {
                        expected.push('┆');
                    }
                    expected.push(if cell < filled { '▰' } else { '▱' });
                }
                assert_eq!(text, expected, "filled={filled}");
            }
            for symbol in ["━", "▔"] {
                for width in [0u16, 1, 6, 80, 120, 160] {
                    let area = ratatui::layout::Rect::new(0, 0, width, 1);
                    let mut direct = ratatui::buffer::Buffer::empty(area);
                    super::super::draw_rainbow_line(&mut direct, area, symbol);
                    let mut via_line = ratatui::buffer::Buffer::empty(area);
                    let line = super::super::rainbow_line(width as usize, symbol);
                    via_line.set_line(0, 0, &line, width);
                    assert_eq!(direct, via_line, "symbol={symbol} width={width}");
                }
            }
        }

        #[test]
        fn draw_line_truncated_stops_row_on_overflowing_wide_grapheme() {
            let spans = [
                Span::styled("ab界", theme::text()),
                Span::styled("X", theme::accent()),
            ];
            let area = ratatui::layout::Rect::new(0, 0, 5, 1);
            let mut buf = ratatui::buffer::Buffer::empty(area);
            super::super::draw_line_truncated(&mut buf, 0, 0, Style::default(), &spans, 3);
            assert_eq!(buf[(0, 0)].symbol(), "a");
            assert_eq!(buf[(1, 0)].symbol(), "b");
            // Column 2 stays empty: `界` (width 2) did not fit, so `"X"` must not spill in.
            assert_eq!(buf[(2, 0)].symbol(), " ");
            assert_eq!(buf[(3, 0)].symbol(), " ");

            let mut wide = ratatui::buffer::Buffer::empty(area);
            super::super::draw_line_truncated(&mut wide, 0, 0, Style::default(), &spans, 5);
            assert_eq!(wide[(0, 0)].symbol(), "a");
            assert_eq!(wide[(1, 0)].symbol(), "b");
            assert_eq!(wide[(2, 0)].symbol(), "界");
            assert_eq!(wide[(4, 0)].symbol(), "X");
        }

        #[test]
        fn draw_line_truncated_preserves_surface_bg_on_wide_continuation_cell() {
            let area = ratatui::layout::Rect::new(0, 0, 5, 1);
            let mut buf = ratatui::buffer::Buffer::empty(area);
            buf.set_style(area, theme::composer());
            let spans = [Span::styled(
                "a😀b",
                theme::text().add_modifier(Modifier::UNDERLINED),
            )];
            super::super::draw_line_truncated(&mut buf, 0, 0, Style::default(), &spans, 5);
            assert_eq!(buf[(0, 0)].symbol(), "a");
            assert_eq!(buf[(1, 0)].symbol(), "😀");
            assert_eq!(buf[(2, 0)].symbol(), " ");
            assert_eq!(buf[(3, 0)].symbol(), "b");
            assert_eq!(buf[(1, 0)].bg, theme::composer().bg.unwrap());
            assert_eq!(buf[(2, 0)].bg, theme::composer().bg.unwrap());
            assert!(buf[(1, 0)].modifier.contains(Modifier::UNDERLINED));
            assert!(!buf[(2, 0)].modifier.contains(Modifier::UNDERLINED));

            // Reverse-video selection highlights must carry REVERSED and fg onto
            // the continuation cell without leaking UNDERLINED.
            let mut rev_buf = ratatui::buffer::Buffer::empty(area);
            let rev_style = theme::accent().add_modifier(Modifier::REVERSED | Modifier::UNDERLINED);
            let rev_spans = [Span::styled("a😀b", rev_style)];
            super::super::draw_line_truncated(&mut rev_buf, 0, 0, Style::default(), &rev_spans, 5);
            assert!(rev_buf[(2, 0)].modifier.contains(Modifier::REVERSED));
            assert!(!rev_buf[(2, 0)].modifier.contains(Modifier::UNDERLINED));
            assert_eq!(rev_buf[(2, 0)].fg, rev_buf[(1, 0)].fg);
        }

        #[test]
        fn halfwidth_kana_wrapping_keeps_link_hitbox_aligned_with_rendered_label() {
            let mut app = App::new(
                std::path::PathBuf::from("/tmp/kit-kana-wrap"),
                "anthropic".into(),
                "claude-sonnet-4".into(),
                String::new(),
            );
            let url = "https://example.com/kana";
            app.apply(Update::test_text(format!(
                "123456789012345\u{ff76}\u{ff9e}\u{ff76}\u{ff9e}界[1]({url})"
            )));
            let mut images = super::super::ImageRuntime::disabled();
            // Width 23 => text_area 22 => inner transcript width 20.
            let mut terminal =
                ratatui::Terminal::new(ratatui::backend::TestBackend::new(23, 12)).unwrap();
            terminal
                .draw(|frame| draw(frame, &mut app, &mut images))
                .unwrap();
            let buffer = terminal.backend().buffer();
            let (row_offset, hit) = app
                .row_links
                .iter()
                .enumerate()
                .find_map(|(row, links)| {
                    links
                        .iter()
                        .find(|hit| hit.url == url)
                        .map(|hit| (row, hit.clone()))
                })
                .expect("link remains clickable after wrapping");
            let x = (app.transcript_left + hit.start) as u16;
            let y = (app.transcript_top + row_offset) as u16;
            assert_eq!(buffer[(x, y)].symbol(), "1");
        }

        #[test]
        fn agent_gauge_and_collapse_whitespace_truncated_match_reference() {
            for filled in 0..=6u64 {
                let spans = super::super::agent_gauge(filled, 6);
                let text: String = spans.iter().map(|s| s.content.as_ref()).collect();
                assert_eq!(
                    text,
                    format!(
                        "{}{} ",
                        "▰".repeat(filled as usize),
                        "▱".repeat((6 - filled) as usize)
                    )
                );
            }
            for sample in [
                "",
                "   ",
                "single",
                "  alpha   beta\t\ngamma   ",
                "abcde   f",
                "ab\u{0301}  界  🚀 tail",
                "لاx🚀y",
            ] {
                let normalized = sample.split_whitespace().collect::<Vec<_>>().join(" ");
                for width in 1..=16 {
                    assert_eq!(
                        super::super::collapse_whitespace_truncated(sample, width),
                        truncate_to_width(&normalized, width),
                        "sample={sample:?} width={width}"
                    );
                }
            }

            let mut app = App::new(
                std::path::PathBuf::from("/tmp/kit-narrow-log"),
                "anthropic".into(),
                "claude-sonnet-4".into(),
                String::new(),
            );
            app.logs.push("🚀error".into());
            let mut terminal =
                ratatui::Terminal::new(ratatui::backend::TestBackend::new(3, 3)).unwrap();
            terminal
                .draw(|frame| {
                    super::super::draw_logs(frame, &app, ratatui::layout::Rect::new(0, 0, 3, 3))
                })
                .unwrap();
            assert_eq!(terminal.backend().buffer()[(1, 1)].symbol(), "e");
        }
    }
}
