import { readFile } from "node:fs/promises";
import { PDFDocument, StandardFonts, rgb } from "pdf-lib";
import { CHICAGO_DOCUMENT_EMAIL } from "./client-document.js";
import { CHICAGO_ESTIMATE_TERMS } from "./client-document-terms.js";

const logoFile = new URL("../../public/metalworks-crm/assets/brand/invoice-estimate-logo-trimmed.png", import.meta.url);
const ink = rgb(0.12, 0.17, 0.22);
const muted = rgb(0.30, 0.37, 0.43);
const accent = rgb(0.62, 0.11, 0.14);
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
  pdf.setTitle(snapshot.documentLabel + " | Chicago Metal Works & Fencing");
  pdf.setAuthor("Chicago Metal Works & Fencing");
  let page;
  let y;

  function write(value, { x = margin, size = 11, font = regular, color = ink } = {}) {
    for (const line of wrap(value, font, size, width - margin - x)) {
      if (y < 72) addPage();
      if (line) page.drawText(line, { x, y, font, size, color });
      y -= size + 5;
    }
  }

  function addPage() {
    page = pdf.addPage([width, height]);
    page.drawRectangle({ x: 0, y: height - 8, width, height: 8, color: accent });
    // The logo sits on its own at the top left; the business name and contact line up beside it.
    const logoSize = logo ? logo.scaleToFit(170, 85) : { width: 0, height: 0 };
    if (logo) page.drawImage(logo, { x: margin, y: height - 34 - logoSize.height, ...logoSize });
    const textX = logo ? margin + logoSize.width + 24 : margin;
    y = height - 34 - logoSize.height / 2 + 6;
    write("Chicago Metal Works & Fencing", { x: textX, font: bold, size: 16 });
    write("708 731 6762  |  " + CHICAGO_DOCUMENT_EMAIL, { x: textX, color: muted, size: 10 });
    y = height - 34 - Math.max(logoSize.height, 40) - 46;
  }

  function section(title, content) {
    if (!content) return;
    if (y < 103) addPage();
    write(title, { font: bold, color: accent, size: 12 });
    write(content);
    y -= 12;
  }

  addPage();
  write(snapshot.documentLabel, { font: bold, size: 32 });
  write("Issued " + issueDate, { color: muted });
  y -= 17;
  section("Prepared for", [snapshot.fullName, snapshot.email, snapshot.phone, snapshot.location].filter(Boolean).join("\n"));
  section("Project", [
    snapshot.projectLabel,
    snapshot.workDate && "Work date: " + snapshot.workDate,
    snapshot.documentType === "estimate" && snapshot.validUntil && "Valid until: " + snapshot.validUntil,
  ].filter(Boolean).join("\n"));
  section("Scope of work", snapshot.description);
  section("Warranty and terms", snapshot.warranty);
  section("Amount", [
    "Total: " + snapshot.total,
    snapshot.documentType === "invoice" && "Amount collected: " + (snapshot.deposit || "$0.00"),
    snapshot.documentType === "invoice" && "Balance remaining: " + (snapshot.balanceDue || "$0.00"),
  ].filter(Boolean).join("\n"));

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
      write(entry.title, { font: bold, color: accent, size: 11 });
      write(entry.body, { size: 10 });
      y -= 7;
    }
    if (y < 120) addPage();
    y -= 22;
    const lineWidth = (width - margin * 2 - 40) / 3;
    terms.signatureLines.forEach((label, index) => {
      const x = margin + index * (lineWidth + 20);
      page.drawLine({ start: { x, y }, end: { x: x + lineWidth, y }, thickness: 0.6, color: ink });
      page.drawText(label, { x, y: y - 13, font: regular, size: 9, color: muted });
    });
    y -= 30;
  }

  const pages = pdf.getPages();
  pages.forEach((entry, index) => {
    entry.drawLine({ start: { x: margin, y: 56 }, end: { x: width - margin, y: 56 }, thickness: 0.6, color: muted });
    entry.drawText("chicagometalworksandfencing.com", { x: margin, y: 40, font: regular, size: 9, color: muted });
    entry.drawText("Page " + (index + 1) + " of " + pages.length, { x: width - margin - 55, y: 40, font: regular, size: 9, color: muted });
  });
  return Buffer.from(await pdf.save());
}
