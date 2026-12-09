import { readFile } from 'node:fs/promises';
import { PDFDocument, rgb } from 'pdf-lib';
import fontkit from '@pdf-lib/fontkit';
import { zipSync, strToU8 } from 'fflate';

export const contactColumns = [['fullName', 'Nombre'], ['phone', 'Teléfono'], ['address', 'Dirección'], ['city', 'Ciudad'], ['relationship', 'Relación']];
export const attachmentTypes = Object.freeze({
  pdf: { name: 'TEC-contactos.pdf', mime: 'application/pdf' },
  xlsx: { name: 'TEC-contactos.xlsx', mime: 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet' }
});

export function contactPhotoRows(sheet) {
  const review = sheet.review;
  const host = sheet.hostName || sheet.hostPhone || review.uncertainHostFields.length;
  return host ? [{
    fullName: sheet.hostName, phone: sheet.hostPhone, location: 'Anfitrión',
    uncertainFields: review.uncertainHostFields.map(field => field === 'hostName' ? 'fullName' : 'phone')
  }, ...sheet.referrals] : sheet.referrals;
}

export function contactAttachmentFormat(phrase) {
  if (/\bcsv\b/.test(phrase)) return 'csv';
  if (/\b(?:excel|xlsx)\b/.test(phrase)) return 'xlsx';
  return 'pdf';
}

const cleanText = value => String(value ?? '').normalize('NFC').replace(/[\p{Cc}\p{Cf}\uFFFE\uFFFF]/gu, ' ').trim();
const escapeXml = value => cleanText(value).replace(/[<>&"]/g, char => ({ '<': '&lt;', '>': '&gt;', '&': '&amp;', '"': '&quot;' })[char]);

function exportRows({ sheet, edits }) {
  return contactPhotoRows(sheet).flatMap((row, index) => {
    const edit = edits?.[index];
    if (edit?.exclude) return [];
    const cells = contactColumns.map(([key], column) => cleanText(edit?.cells?.[column] ?? row[key]));
    const pending = contactColumns.flatMap(([key, label], column) =>
      ((row.uncertainFields.includes(key) && (!edit || !cells[column])) || (column < 2 && !cells[column])) ? [label] : []);
    return [{ location: cleanText(row.location) || 'Renglón ' + (index + 1), cells, pending }];
  });
}

const fontPath = new URL('../public/coach/vendor/pdfjs/6.4.299/standard_fonts/LiberationSans-Regular.ttf', import.meta.url);
let fontBytes;

function wrap(value, font, size, width) {
  const lines = [];
  let line = '';
  for (const word of value.split(/\s+/u)) {
    const joined = line ? line + ' ' + word : word;
    if (font.widthOfTextAtSize(joined, size) <= width) {
      line = joined;
      continue;
    }
    if (line) lines.push(line);
    line = '';
    for (const char of word) {
      if (line && font.widthOfTextAtSize(line + char, size) > width) {
        lines.push(line);
        line = '';
      }
      line += char;
    }
  }
  if (line) lines.push(line);
  return lines;
}

async function exportPdf(rows, notice) {
  const pdf = await PDFDocument.create();
  pdf.setTitle('TEC Coach · Hoja de contactos');
  pdf.registerFontkit(fontkit);
  fontBytes ||= readFile(fontPath);
  const font = await pdf.embedFont(await fontBytes, { subset: true });
  const ink = rgb(.08, .14, .25);
  const muted = rgb(.26, .31, .41);
  const attention = rgb(.48, .24, .05);
  let page, y;
  function addPage() {
    page = pdf.addPage([612, 792]);
    page.drawText('TEC Coach · Hoja de contactos', { font, size: 22, color: ink, x: 36, y: 738 });
    y = 708;
    for (const line of wrap(notice, font, 10, 540)) {
      page.drawText(line, { font, size: 10, color: muted, x: 36, y });
      y -= 14;
    }
    y -= 14;
  }
  addPage();
  for (const { location, cells: [name, phone, address, city, relation], pending } of rows) {
    const title = wrap([location, name || 'Nombre pendiente'].join(' · '), font, 13, 540);
    const details = [phone ? 'Teléfono ' + phone : 'Teléfono pendiente', [address, city].filter(Boolean).join(' · '),
      relation && 'Relación ' + relation].filter(Boolean).flatMap(line => wrap(line, font, 11, 540));
    const flags = pending.length ? wrap('Por revisar: ' + pending.join(', '), font, 10, 540) : [];
    if (y - title.length * 16 - details.length * 14 - flags.length * 13 < 48) addPage();
    for (const [lines, size, height, color] of [[title, 13, 16, ink], [details, 11, 14, ink], [flags, 10, 13, attention]]) {
      for (const line of lines) {
        page.drawText(line, { font, size, color, x: 36, y });
        y -= height;
      }
    }
    y -= 8;
    page.drawLine({ start: { x: 36, y }, end: { x: 576, y }, color: rgb(.84, .88, .93), thickness: .7 });
    y -= 18;
  }
  return Buffer.from(await pdf.save());
}

function exportXlsx(contacts, notice) {
  const ns = 'http://schemas.openxmlformats.org/spreadsheetml/2006/main';
  const rel = 'http://schemas.openxmlformats.org/officeDocument/2006/relationships/';
  const packageRel = 'http://schemas.openxmlformats.org/package/2006/relationships';
  const types = 'http://schemas.openxmlformats.org/package/2006/content-types';
  const plainRows = [[notice], ['Renglón', ...contactColumns.map(([, label]) => label), 'Por revisar'],
    ...contacts.map(row => [row.location, ...row.cells, row.pending.join(', ')])];
  const rows = plainRows.map((row, index) => {
    const number = index + 1;
    return `<row r="${number}">${row.map((cell, column) => `<c r="${String.fromCharCode(65 + column)}${number}" t="inlineStr"><is><t xml:space="preserve">${escapeXml(cell)}</t></is></c>`).join('')}</row>`;
  }).join('');
  const entries = {
    '[Content_Types].xml': `<Types xmlns="${types}">
      <Default Extension="xml" ContentType="application/xml"/><Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>
      <Override PartName="/xl/workbook.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/>
      <Override PartName="/xl/worksheets/sheet1.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/></Types>`,
    '_rels/.rels': `<Relationships xmlns="${packageRel}"><Relationship Id="rId1" Type="${rel}officeDocument" Target="xl/workbook.xml"/></Relationships>`,
    'xl/workbook.xml': `<workbook xmlns="${ns}" xmlns:r="${rel.slice(0, -1)}"><sheets><sheet name="Contactos" sheetId="1" r:id="rId1"/></sheets></workbook>`,
    'xl/_rels/workbook.xml.rels': `<Relationships xmlns="${packageRel}"><Relationship Id="rId1" Type="${rel}worksheet" Target="worksheets/sheet1.xml"/></Relationships>`,
    'xl/worksheets/sheet1.xml': `<worksheet xmlns="${ns}">
      <cols>${[20, 29, 19, 40, 18, 23, 31].map((width, i) => `<col min="${i + 1}" max="${i + 1}" width="${width}" customWidth="1"/>`).join('')}</cols>
      <sheetData>${rows}</sheetData><autoFilter ref="A2:G${plainRows.length}"/>
      <mergeCells count="1"><mergeCell ref="A1:G1"/></mergeCells></worksheet>`
  };
  return Buffer.from(zipSync(Object.fromEntries(Object.entries(entries).map(([name, xml]) => [name, strToU8(xml)]))));
}

export async function buildContactAttachment(photo, format) {
  const rows = exportRows(photo);
  if (!rows.length) return null;
  const quality = photo.sheet.review.overflow || photo.sheet.review.lowResolution ? ' La foto puede contener campos poco legibles o filas omitidas.' : '';
  const notice = photo.edits
    ? 'Revisión guardada en TEC. Comprueba los campos marcados antes de usar la lista.' + quality
    : 'Borrador de la foto. Verifica nombres y teléfonos antes de usar esta lista.' + quality;
  return format === 'xlsx' ? exportXlsx(rows, notice) : exportPdf(rows, notice);
}
