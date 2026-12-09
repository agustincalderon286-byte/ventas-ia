import { sheetsPhoneKey } from './coach-sheets-transfer.js';

const receipt = (text, retry = false) => ({ text, retry });

export function createCoachPhotoCapture({ saveNative, sheets, transfer, getSeller }) {
  return async function capture({ owner, id, sheet, isCurrent }) {
    if (sheet.documentType !== 'referrals') return receipt('');
    const phones = new Set();
    const referrals = [];
    for (const row of sheet.referrals) {
      const phone = sheetsPhoneKey(row.phone);
      if (!row.fullName?.trim() || !phone || phones.has(phone) ||
          row.uncertainFields.some(field => field === 'phone' || field === 'fullName')) continue;
      phones.add(phone);
      referrals.push({
        fullName: row.fullName, phone, address: row.address, city: row.city, relationship: row.relationship
      });
    }
    const pending = sheet.referrals.length - referrals.length;
    if (!referrals.length) return receipt('La hoja quedó para revisar. Necesito al menos un referido con nombre y teléfono legibles para guardarla.');
    if (!await isCurrent()) return receipt('', true);
    const seller = await getSeller(owner);
    if (!seller || !await isCurrent()) return receipt('', true);
    const hostName = sheet.hostName || '';
    const hostPhone = sheetsPhoneKey(sheet.hostPhone);
    const header = sheet.header;
    let saved;
    try {
      saved = await saveNative(seller, {
        hostName, hostPhone, referrals, giftSelected: header?.gift || '',
        representativeName: header?.representativeName || '', representativePhone: header?.representativePhone || '',
        notes: 'Captura de foto en Mensajes del Coach.' + (pending ? ' Referidos pendientes de revisar: ' + pending + '.' : '')
      }, 'photo-' + id);
    } catch {
      return receipt('No pude confirmar el guardado en TEC. Escribe «Guarda la hoja» para reintentar.', true);
    }
    const summary = 'Guardados en tus hojas de TEC: ' + saved.savedReferralCount + '.' +
      (pending ? ' Revisa en la imagen ' + pending + ' renglones incompletos o repetidos.' : '');
    try {
      const selectedBook = await sheets.getConnection(owner);
      if (!selectedBook) return receipt(summary);
      if (!hostName || sheet.review.uncertainHostFields.includes('hostName')) {
        return receipt(summary + ' Falta el nombre del cliente para copiar su grupo a Google Sheets.');
      }
      const { token, ...book } = await sheets.access(owner);
      if (book.grant !== selectedBook.grant || book.spreadsheetId !== selectedBook.spreadsheetId ||
          book.referralsSheetId !== selectedBook.referralsSheetId) {
        return receipt(summary + ' La conexión de Google Sheets cambió.', true);
      }
      const current = async () => {
        if (!await isCurrent()) return false;
        const latest = await sheets.getConnection(owner);
        return latest?.grant === book.grant && latest.spreadsheetId === book.spreadsheetId &&
          latest.referralsSheetId === book.referralsSheetId;
      };
      const ctx = { owner, session: 'coach-photo:' + id, sellerName: seller.name || '',
        grant: book.grant, workbook: book, access: token, isCurrent: current };
      const draft = await transfer.preview(ctx, { kind: 'referrals', hostName, hostPhone, referrals });
      const selected = draft.rows.filter(row => row.status === 'new').map(row => row.index);
      if (!selected.length) return receipt(summary + ' Google Sheets ya tiene coincidencias para revisar.');
      const result = await transfer.confirm(ctx, { previewId: draft.previewId, selected });
      return receipt(summary + ' Copia nueva en Google Sheets: ' + result.written + '.' +
        (draft.rows.length > selected.length ? ' Las coincidencias quedaron fuera de la copia.' : ''));
    } catch {
      return receipt(summary + ' No pude confirmar la copia en Google Sheets. Puedes escribir «Guarda la hoja» para reintentar.', true);
    }
  };
}
