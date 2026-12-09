import { readFile } from 'node:fs/promises';
import { PDFDocument, rgb } from 'pdf-lib';
import fontkit from '@pdf-lib/fontkit';
import { zipSync, strToU8 } from 'fflate';
import sharp from 'sharp';

export const contactColumns = [['fullName', 'Nombre'], ['phone', 'Teléfono'], ['address', 'Dirección'], ['city', 'Ciudad'], ['relationship', 'Relación']];
export const attachmentTypes = Object.freeze({
  pdf: { name: 'TEC-contactos.pdf', mime: 'application/pdf' },
  jpg: { name: 'TEC-4-en-14.jpg', mime: 'image/jpeg' },
  xlsx: { name: 'TEC-contactos.xlsx', mime: 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet' }
});

export function contactPhotoRows(sheet) {
  const review = sheet.review;
  const host = sheet.hostName || sheet.hostPhone || review.uncertainHostFields.length || sheet.header?.clientPhones.length;
  return host ? [{
    fullName: sheet.hostName, phone: sheet.hostPhone, location: 'Anfitrión', isHost: true,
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
    return [{ location: cleanText(row.location) || 'Renglón ' + (index + 1), cells, pending, isHost: row.isHost }];
  });
}

const fontPath = new URL('../public/coach/vendor/pdfjs/6.4.299/standard_fonts/LiberationSans-Regular.ttf', import.meta.url);
const boldFontPath = new URL('../public/coach/vendor/pdfjs/6.4.299/standard_fonts/LiberationSans-Bold.ttf', import.meta.url);
let fontBytes;
let boldFontBytes;
const ink = rgb(.08, .14, .25);
const muted = rgb(.26, .31, .41);
const attention = rgb(.48, .24, .05);
const rule = rgb(.67, .71, .77);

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

async function createContactPdf(title) {
  const pdf = await PDFDocument.create();
  pdf.setTitle(title);
  pdf.registerFontkit(fontkit);
  fontBytes ||= readFile(fontPath);
  const font = await pdf.embedFont(await fontBytes, { subset: true });
  return { pdf, font };
}

async function exportPdf(rows, notice) {
  const { pdf, font } = await createContactPdf('TEC Coach · Hoja de contactos');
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

async function exportContactImage(rows, notice) {
  const { font } = await createContactPdf('TEC Coach');
  const width = 900;
  let y = 54;
  const content = [];
  function write(value, size, color, bold = false) {
    for (const line of wrap(value, font, size, width - 76)) {
      content.push('<text x="38" y="' + y + '" font-size="' + size + '" fill="' + color +
        '" font-weight="' + (bold ? 'bold' : 'normal') + '">' + escapeXml(line) + '</text>');
      y += size + 7;
    }
  }
  write('Hoja de contactos', 36, '#14243c', true);
  write(notice, 21, '#435269');
  for (const { location, cells: [name, phone, address, city, relation], pending } of rows) {
    y += 14;
    content.push('<path d="M38 ' + (y - 24) + 'H862" stroke="#b6c0ce"/>');
    write((name || 'Nombre pendiente') + ' · ' + location, 28, '#14243c', true);
    write(phone || 'Teléfono pendiente', 26, '#14243c');
    const details = [address, city, relation].filter(Boolean).join(' · ');
    if (details) write(details, 23, '#435269');
    if (pending.length) write('Por revisar · ' + pending.join(', '), 21, '#7a3d0d');
  }
  const height = y + 22;
  const svg = Buffer.from('<svg xmlns="http://www.w3.org/2000/svg" width="' + width + '" height="' + height +
    '" font-family="Liberation Sans, Arial, sans-serif"><rect width="100%" height="100%" fill="white"/>' + content.join('') + '</svg>');
  const native = await sharp(svg).jpeg({ quality: 76, mozjpeg: true }).toBuffer();
  return native.length <= 420_000 ? native : sharp(svg).resize({ width: 730 }).jpeg({ quality: 65, mozjpeg: true }).toBuffer();
}

function referralSlot(location) {
  const position = /^(izquierda|derecha)[\s·:,-]+fila\s+([1-5])$/iu.exec(location);
  if (!position) return null;
  return Number(position[2]) - 1 + (position[1].toLowerCase() === 'derecha' ? 5 : 0);
}

function placeReferrals(rows) {
  const contacts = rows.filter(row => !row.isHost).map(row => ({ ...row, slot: referralSlot(row.location) }));
  const counts = new Map();
  for (const { slot } of contacts) counts.set(slot, (counts.get(slot) || 0) + 1);
  const slots = Array(10).fill(null);
  const unplaced = [];
  for (const contact of contacts) {
    if (contact.slot !== null && counts.get(contact.slot) === 1) slots[contact.slot] = contact;
    else unplaced.push({ ...contact, checkLocation: true });
  }
  for (const contact of unplaced) {
    const open = slots.indexOf(null);
    if (open === -1) slots.push(contact);
    else slots[open] = contact;
  }
  return slots;
}

function createImageSheet(regularFace, boldFace, regularBytes, boldBytes) {
  const fonts = new Map([[regularFace, fontkit.create(regularBytes)], [boldFace, fontkit.create(boldBytes)]]);
  const pages = [];
  const width = 612;
  const height = 792;
  const css = color => color ? 'rgb(' + [color.red, color.green, color.blue].map(part => Math.round(part * 255)).join(',') + ')' : 'none';
  return {
    addPage() {
      const elements = [];
      pages.push(elements);
      return {
        drawText(text, { x, y, font, size, color }) {
          const face = fonts.get(font);
          const scale = size / face.unitsPerEm;
          const { glyphs, positions } = face.layout(text);
          let cursor = 0;
          elements.push('<g fill="' + css(color) + '" transform="translate(' + x + ' ' + (height - y) + ') scale(' + scale + ' ' + (-scale) + ')">');
          for (const [index, glyph] of glyphs.entries()) {
            const position = positions[index];
            elements.push('<path d="' + glyph.path.toSVG() + '" transform="translate(' + (cursor + position.xOffset) + ' ' + position.yOffset + ')"/>');
            cursor += position.xAdvance;
          }
          elements.push('</g>');
        },
        drawLine({ start, end, color, thickness }) {
          elements.push('<line x1="' + start.x + '" y1="' + (height - start.y) + '" x2="' + end.x + '" y2="' + (height - end.y) +
            '" stroke="' + css(color) + '" stroke-width="' + thickness + '"/>');
        },
        drawRectangle({ x, y, width, height: boxHeight, color, borderColor, borderWidth }) {
          elements.push('<rect x="' + x + '" y="' + (height - y - boxHeight) + '" width="' + width + '" height="' + boxHeight +
            '" fill="' + css(color) + '" stroke="' + css(borderColor) + '" stroke-width="' + (borderWidth || 0) + '"/>');
        }
      };
    },
    async jpeg() {
      const body = pages.map((elements, index) => '<g transform="translate(0 ' + (index * (height + 12)) + ')">' +
        '<rect width="' + width + '" height="' + height + '" fill="white"/>' + elements.join('') + '</g>').join('');
      const total = pages.length * (height + 12) - 12;
      const svg = Buffer.from('<svg xmlns="http://www.w3.org/2000/svg" width="' + width + '" height="' + total +
        '" viewBox="0 0 ' + width + ' ' + total + '"><rect width="100%" height="100%" fill="#e0e5ed"/>' + body + '</svg>');
      const render = sharp(svg, { density: 144 });
      const jpg = await render.clone().jpeg({ quality: 79, mozjpeg: true }).toBuffer();
      return jpg.length <= 430_000 ? jpg : render.resize({ width: 930 }).jpeg({ quality: 67, mozjpeg: true }).toBuffer();
    }
  };
}

async function exportReferralSheet(rows, notice, sheet, format) {
  const { pdf, font } = await createContactPdf('TEC Coach · Programa de Regalos 4 en 14');
  boldFontBytes ||= readFile(boldFontPath);
  const boldBytes = await boldFontBytes;
  const bold = await pdf.embedFont(boldBytes, { subset: true });
  const image = format === 'jpg' ? createImageSheet(font, bold, await fontBytes, boldBytes) : null;
  const renderer = image || pdf;
  const host = rows.find(row => row.isHost);
  const header = sheet.header;
  const [hostName = '', hostPhone = ''] = host?.cells ?? [];
  // A correction of the single phone in the private review takes precedence
  // over the numbers transcribed from the photo.
  const showTranscribedPhones = host && hostPhone === cleanText(sheet.hostPhone) && header?.clientPhones.length;
  const customerPhones = showTranscribedPhones ? header.clientPhones.map(cleanText).join(' / ') : hostPhone;
  const checkCustomerPhones = showTranscribedPhones ? header.uncertainFields.includes('clientPhones') :
    host?.pending.includes('Teléfono') || (host && !hostPhone && header?.uncertainFields.includes('clientPhones'));
  const slots = placeReferrals(rows);
  const appendix = [];
  let page;

  function draw(value, x, y, { size = 9, color = ink, face = font } = {}) {
    page.drawText(value, { x, y, font: face, size, color });
  }

  function line(x, y, width) {
    page.drawLine({ start: { x, y }, end: { x: x + width, y }, color: rule, thickness: .55 });
  }

  function field(label, value, x, y, width, needsReview, reference) {
    let size = 10;
    let lines = wrap(value, font, size, width);
    if (lines.length > 1) {
      size = 8.5;
      lines = wrap(value, font, size, width);
    }
    const overflow = lines.length > 1;
    if (overflow) appendix.push({ reference, label, value, needsReview });
    draw(label + (needsReview ? ' *' : ''), x, y, { size: 7.5, color: needsReview ? attention : muted, face: bold });
    line(x, y - 13, width);
    if (value) draw(overflow ? 'Ver anexo' : lines[0], x + 1, y - 10.5, { size, color: needsReview ? attention : ink });
  }

  function checkbox(x, y) {
    page.drawRectangle({ x, y, width: 6, height: 6, borderColor: rule, borderWidth: .55 });
  }

  function card(row, number, x, top) {
    const width = 265;
    const left = x + 10;
    const reference = 'Contacto ' + number;
    const [name = '', phone = '', address = '', city = '', relationship = ''] = row?.cells ?? [];
    const pending = row?.pending ?? [];
    page.drawRectangle({ x, y: top - 115, width, height: 115, borderColor: ink, borderWidth: .65 });
    draw(reference, left, top - 12, { size: 8, face: bold });
    if (row?.checkLocation) draw('Ubicación por revisar', x + 165, top - 12, { size: 8, color: attention });
    field('Nombre', name, left, top - 23, 245, pending.includes('Nombre'), reference);
    field('Dirección', address, left, top - 42, 245, pending.includes('Dirección'), reference);
    field('Ciudad', city, left, top - 61, 128, pending.includes('Ciudad'), reference);
    field('Teléfono', phone, x + 148, top - 61, 107, pending.includes('Teléfono'), reference);
    field('Relación con el cliente', relationship, left, top - 80, 245, pending.includes('Relación'), reference);
    draw('Trabaja  Sí', left, top - 103, { size: 7.5, color: muted });
    draw('No', left + 47, top - 103, { size: 7.5, color: muted });
    draw('Horario  Día', left + 75, top - 103, { size: 7.5, color: muted });
    draw('Noche', left + 128, top - 103, { size: 7.5, color: muted });
    draw('Dueño', left + 174, top - 103, { size: 7.5, color: muted });
    draw('Renta', left + 216, top - 103, { size: 7.5, color: muted });
    for (const offset of [36, 59, 115, 152, 198, 239]) checkbox(left + offset, top - 104);
    draw('Conoce Royal Prestige', left, top - 112, { size: 7.5, color: muted });
    line(left + 79, top - 112, 82);
    draw('Crédito', left + 174, top - 112, { size: 7.5, color: muted });
    line(left + 201, top - 112, 44);
  }

  for (let offset = 0; offset < slots.length; offset += 10) {
    page = renderer.addPage([612, 792]);
    page.drawRectangle({ x: 36, y: 729, width: 540, height: 32, color: ink });
    draw('PROGRAMA DE REGALOS', 47, 740, { size: 16, color: rgb(1, 1, 1), face: bold });
    draw('4 EN 14 · TEC COACH', 465, 741, { size: 9, color: rgb(1, 1, 1), face: bold });
    field('Nombre del cliente', hostName, 36, 716, 262, host?.pending.includes('Nombre'), 'Cliente');
    field('Teléfono del cliente', customerPhones, 311, 716, 265, checkCustomerPhones, 'Cliente');
    for (const [key, label, x, y, width] of [
      ['gift', 'Regalo', 36, 693, 145],
      ['representativeName', 'Representante', 194, 693, 182],
      ['representativePhone', 'Tel. del representante', 389, 693, 187],
      ['startDate', 'Fecha de inicio', 36, 670, 170],
      ['expirationDate', 'Fecha de vencimiento', 219, 670, 157]
    ]) field(label, cleanText(header?.[key]), x, y, width, header?.uncertainFields.includes(key), 'Cabecera');
    if (offset) draw('Continuación', 389, 656, { size: 10, face: bold });
    const count = offset ? slots.length - offset : 10;
    for (let index = 0; index < count; index++) {
      card(slots[offset + index], offset + index + 1, 36 + Math.floor(index / 5) * 275, 645 - (index % 5) * 120);
    }
    let y = 38;
    for (const note of [...wrap(notice, font, 9, 540), '* Campo por revisar.']) {
      draw(note, 36, y, { color: muted });
      y -= 12;
    }
  }
  if (appendix.length) {
    let y = 0;
    // The only repeated fields across pages are from the customer header.
    const uniqueFields = new Map(appendix.map(item => [item.reference + ' · ' + item.label, item]));
    for (const [label, { value, needsReview }] of uniqueFields) {
      const lines = wrap(value, font, 11, 540);
      if (y - lines.length * 15 < 52) {
        page = renderer.addPage([612, 792]);
        draw('Anexo · Campos completos', 36, 738, { size: 18, face: bold });
        y = 707;
      }
      draw(label + (needsReview ? ' *' : ''), 36, y, { size: 10, face: bold });
      y -= 17;
      for (const valueLine of lines) {
        draw(valueLine, 36, y, { size: 11, color: needsReview ? attention : ink });
        y -= 15;
      }
      y -= 13;
    }
  }
  return image ? image.jpeg() : Buffer.from(await pdf.save());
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
  if (format === 'xlsx') return exportXlsx(rows, notice);
  if (photo.sheet.documentType === 'referrals') return exportReferralSheet(rows, notice, photo.sheet, format);
  return format === 'jpg' ? exportContactImage(rows, notice) : exportPdf(rows, notice);
}
