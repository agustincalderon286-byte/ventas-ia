import { readFile } from "node:fs/promises";
import { PDFDocument, StandardFonts, rgb } from "pdf-lib";
import { CHICAGO_DOCUMENT_COMPANY } from "./client-document.js";
import { CHICAGO_ESTIMATE_TERMS } from "./client-document-terms.js";

const logoFile = new URL("../../public/metalworks-crm/assets/brand/invoice-estimate-logo-trimmed.png", import.meta.url);
const ink = rgb(0.12, 0.17, 0.22);
const muted = rgb(0.30, 0.37, 0.43);
const accent = rgb(0.62, 0.11, 0.14);
const panel = rgb(0.975, 0.965, 0.95);
const rule = rgb(0.84, 0.82, 0.78);
const width = 612;
const height = 792;
const margin = 48;

function pdfText(value, font) {
  return Array.from(String(value || "").normalize("NFC").replace(/[\u0000-\u0009\u000b-\u001f]/g, " "),
    (char) => { try { if (char !== "\n") font.encodeText(char); return char; } catch { return "?"; } }).join("");
}

function wrap(value, font, size, maxWidth) {
  const lines = [];
  for (const paragraph of pdfText(value, font).split("\n")) {
    let line = "";
    for (const word of paragraph.split(/\s+/).filter(Boolean)) {
      const next = line ? line + " " + word : word;
      if (font.widthOfTextAtSize(next, size) <= maxWidth) {
        line = next;
        continue;
      }
      if (line) lines.push(line);
      line = "";
      for (const char of word) {
        if (line && font.widthOfTextAtSize(line + char, size) > maxWidth) {
          lines.push(line);
          line = "";
        }
        line += char;
      }
    }
    lines.push(line);
  }
  return lines;
}

export async function buildChicagoDocumentPdf(snapshot, now = new Date()) {
  const pdf = await PDFDocument.create();
  const regular = await pdf.embedFont(StandardFonts.Helvetica);
  const bold = await pdf.embedFont(StandardFonts.HelveticaBold);
  const logo = await readFile(logoFile).then((bytes) => pdf.embedPng(bytes)).catch(() => null);
  const issueDate = new Intl.DateTimeFormat("en-US", { dateStyle: "medium", timeZone: "America/Chicago" }).format(now);
  const company = CHICAGO_DOCUMENT_COMPANY;
  pdf.setTitle(snapshot.documentLabel + " | " + company.name);
  pdf.setAuthor(company.name);
  let page;
  let y;

  function write(value, { x = margin, size = 11, font = regular, color = ink, maxWidth = width - margin - x } = {}) {
    for (const line of wrap(value, font, size, maxWidth)) {
      if (y < 72) addPage();
      if (line) page.drawText(line, { x, y, font, size, color });
      y -= size + 5;
    }
  }

  function drawRight(text, { right = width - margin, top, size = 10, font = regular, color = ink }) {
    const clean = pdfText(text, font);
    page.drawText(clean, { x: right - font.widthOfTextAtSize(clean, size), y: top, font, size, color });
  }

  function addPage() {
    page = pdf.addPage([width, height]);
    page.drawRectangle({ x: 0, y: height - 8, width, height: 8, color: accent });
    // Logo on the left; the business name and how to reach it on the right, on every page.
    // Full-size logo on the first page, a smaller one after it to leave room for text.
    const first = pdf.getPageCount() === 1;
    const logoSize = logo ? logo.scaleToFit(first ? 170 : 120, first ? 85 : 60) : { width: 0, height: 0 };
    if (logo) page.drawImage(logo, { x: margin, y: height - 34 - logoSize.height, ...logoSize });
    const top = height - 50;
    drawRight(company.name, { top, size: 15, font: bold });
    drawRight(company.phone + "  |  " + company.email, { top: top - 19, size: 9.5, color: muted });
    drawRight(company.website, { top: top - 33, size: 9.5, color: muted });
    y = height - 34 - Math.max(logoSize.height, 40) - (first ? 46 : 36);
  }

  // Two boxes side by side: who does the work and who it is for.
  function partyBoxes(boxes) {
    const gap = 16;
    const boxWidth = (width - margin * 2 - gap) / 2;
    const pad = 12;
    const laid = boxes.map((box) => box.lines.flatMap(([text, font]) =>
      wrap(text, font, 10, boxWidth - pad * 2).map((line) => [line, font])));
    const boxHeight = pad * 2 + 16 + Math.max(...laid.map((lines) => lines.length)) * 14;
    const top = y + 4;
    boxes.forEach((box, index) => {
      const x = margin + index * (boxWidth + gap);
      page.drawRectangle({ x, y: top - boxHeight, width: boxWidth, height: boxHeight, color: panel, borderColor: rule, borderWidth: 0.6 });
      page.drawText(box.title, { x: x + pad, y: top - pad - 8, font: bold, size: 8.5, color: accent });
      laid[index].forEach(([line, font], row) => {
        if (line) page.drawText(line, { x: x + pad, y: top - pad - 26 - row * 14, font, size: 10, color: ink });
      });
    });
    y = top - boxHeight - 24;
  }

  function section(title, content) {
    if (!content) return;
    if (y < 103) addPage();
    write(title, { font: bold, color: accent, size: 11 });
    write(content, { size: 10.5 });
    y -= 10;
  }

  addPage();
  const isEstimate = snapshot.documentType === "estimate";
  write(snapshot.documentLabel, { font: bold, size: 30 });
  const metaTop = y + 32;
  const meta = [
    snapshot.reference && [snapshot.documentLabel + " No.", snapshot.reference],
    ["Date", issueDate],
    isEstimate && snapshot.validUntil && ["Valid until", snapshot.validUntil],
  ].filter(Boolean);
  meta.forEach(([label, value], row) => {
    drawRight(value, { top: metaTop - row * 15, size: 10, font: bold });
    drawRight(label + "  ", { right: width - margin - bold.widthOfTextAtSize(pdfText(value, bold), 10), top: metaTop - row * 15, size: 10, color: muted });
  });
  y = Math.min(y, metaTop - meta.length * 15) - 14;

  const missing = "Not provided";
  partyBoxes([
    { title: "CONTRACTOR", lines: [
      [company.name, bold], ["Owner: " + company.owner, regular], [company.phone, regular],
      [company.email, regular], [company.website, regular],
    ] },
    { title: "CUSTOMER", lines: [
      [snapshot.fullName || missing, bold], [snapshot.phone || missing, regular], [snapshot.email || missing, regular],
      ["Job address: " + (snapshot.jobAddress || snapshot.location || missing), regular],
    ] },
  ]);

  section("Project", [
    snapshot.projectLabel,
    snapshot.workDate && "Work date: " + snapshot.workDate,
  ].filter(Boolean).join("\n"));
  section("Scope of work", snapshot.description);
  section("Warranty", snapshot.warranty);

  // Price summary, right-aligned like a receipt.
  const rows = [
    ["Total", snapshot.total || "$0.00"],
    !isEstimate && ["Amount collected", snapshot.deposit || "$0.00"],
    !isEstimate && ["Balance due", snapshot.balanceDue || "$0.00"],
  ].filter(Boolean);
  const boxWidth = 230;
  const boxHeight = 20 + rows.length * 20;
  if (y - boxHeight < 90) addPage();
  const boxX = width - margin - boxWidth;
  page.drawRectangle({ x: boxX, y: y - boxHeight + 12, width: boxWidth, height: boxHeight, color: panel, borderColor: rule, borderWidth: 0.6 });
  rows.forEach(([label, value], row) => {
    const top = y - 8 - row * 20;
    const strong = row === rows.length - 1;
    page.drawText(label, { x: boxX + 12, y: top, font: strong ? bold : regular, size: strong ? 12 : 10.5, color: strong ? ink : muted });
    drawRight(value, { right: boxX + boxWidth - 12, top, size: strong ? 12 : 10.5, font: strong ? bold : regular });
  });
  y -= boxHeight + 16;
  if (isEstimate) {
    write("Please review the Project Terms & Customer Agreement on the next page before approving this estimate.",
      { size: 9.5, color: muted });
  }

  if (snapshot.documentType === "estimate") {
    // Every estimate carries the project terms on their own page, with room to sign.
    const terms = CHICAGO_ESTIMATE_TERMS;
    addPage();
    write(terms.title, { font: bold, size: 20 });
    y -= 4;
    write(terms.intro, { size: 10, color: muted });
    y -= 8;
    for (const entry of terms.sections) {
      if (y < 110) addPage();
      write(entry.title, { font: bold, color: accent, size: 10.5 });
      write(entry.body, { size: 9.5 });
      y -= 5;
    }
    // Both sides sign: the customer and the owner for the company.
    const signers = [
      ["Customer signature", snapshot.fullName || ""],
      ["Contractor signature", company.owner + ", Owner"],
    ];
    if (y < 64 + signers.length * 44) addPage();
    y -= 14;
    const columns = [0.42, 0.38, 0.2];
    const gap = 16;
    const usable = width - margin * 2 - gap * (columns.length - 1);
    for (const [signatureLabel, printedName] of signers) {
      y -= 22;
      let x = margin;
      [[signatureLabel, ""], ["Printed name", printedName], ["Date", ""]].forEach(([label, filled], index) => {
        const lineWidth = usable * columns[index];
        if (filled) page.drawText(pdfText(filled, regular), { x, y: y + 4, font: regular, size: 10, color: ink });
        page.drawLine({ start: { x, y }, end: { x: x + lineWidth, y }, thickness: 0.6, color: ink });
        page.drawText(label, { x, y: y - 12, font: regular, size: 8.5, color: muted });
        x += lineWidth + gap;
      });
      y -= 22;
    }
  }

  const pages = pdf.getPages();
  pages.forEach((entry, index) => {
    entry.drawLine({ start: { x: margin, y: 56 }, end: { x: width - margin, y: 56 }, thickness: 0.6, color: muted });
    entry.drawText(company.name + "  |  " + company.website, { x: margin, y: 40, font: regular, size: 9, color: muted });
    entry.drawText("Page " + (index + 1) + " of " + pages.length, { x: width - margin - 55, y: 40, font: regular, size: 9, color: muted });
  });
  return Buffer.from(await pdf.save());
}
