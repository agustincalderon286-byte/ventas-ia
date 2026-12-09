import assert from 'node:assert/strict';
import test from 'node:test';
import { createCoachPhotoCapture } from '../src/coach-photo-capture.js';

const row = (fullName, phone, uncertainFields = []) => ({ fullName, phone, uncertainFields });
const sheet = {
  documentType: 'referrals', hostName: 'Cliente ficticio', hostPhone: '',
  review: { uncertainHostFields: [] }, referrals: [
    row('Ana de ejemplo', '312-555-0112'),
    row('Mario de ejemplo', '312-555-0113', ['phone']),
    row('Carla de ejemplo', '312-555-0114'),
    row('Ana de ejemplo', '+1 (312) 555-0112')
  ]
};

test('la foto guarda referidos válidos primero y usa sólo la hoja y el permiso vigentes del vendedor', async () => {
  const owner = 'vendedor-uno';
  const destination = { grant: 'permiso', spreadsheetId: 'hoja-uno', referralsSheetId: 1 };
  const calls = [];
  const capture = createCoachPhotoCapture({
    getSeller: async id => ({ _id: id, name: 'Vendedor de prueba' }),
    saveNative: async (seller, payload, requestId) => {
      calls.push('native');
      assert.equal(seller._id, owner);
      assert.equal(requestId, 'photo-mensaje');
      assert.deepEqual(payload.referrals.map(x => x.phone), ['3125550112', '3125550114']);
      return { savedReferralCount: 2 };
    },
    sheets: {
      getConnection: async id => { assert.equal(id, owner); return destination; },
      access: async id => { assert.equal(id, owner); return { ...destination, token: 'prueba' }; },
      current: async (id, grant) => id === owner && grant === destination.grant
    },
    transfer: {
      preview: async (ctx, payload) => {
        calls.push('preview');
        assert.equal(ctx.owner, owner);
        assert.equal(ctx.workbook.spreadsheetId, 'hoja-uno');
        assert.equal(await ctx.isCurrent(), true);
        assert.equal(payload.hostName, sheet.hostName);
        return { previewId: 'prueba', rows: [{ index: 0, status: 'duplicate' }, { index: 1, status: 'new' }] };
      },
      confirm: async (_ctx, choice) => {
        calls.push('confirm');
        assert.deepEqual(choice, { previewId: 'prueba', selected: [1] });
        return { written: 1 };
      }
    }
  });
  const { text: receipt } = await capture({ owner, id: 'mensaje', sheet, isCurrent: async () => true });
  assert.deepEqual(calls, ['native', 'preview', 'confirm']);
  assert.match(receipt, /en tus hojas de TEC: 2/);
  assert.match(receipt, /Google Sheets: 1/);
  assert.match(receipt, /2 renglones/);
});

test('una falla de Google no revierte lo guardado en TEC ni se escribe para un número desvinculado', async () => {
  let writes = 0;
  const capture = createCoachPhotoCapture({
    getSeller: async () => ({ _id: 'vendedor-uno' }),
    saveNative: async () => { writes++; return { savedReferralCount: 2 }; },
    sheets: { getConnection: async () => { throw new Error('Google no disponible'); } }
  });
  const input = { owner: 'vendedor-uno', id: 'mensaje', sheet };
  assert.equal((await capture({ ...input, isCurrent: async () => false })).text, '');
  assert.equal(writes, 0);
  const receipt = await capture({ ...input, isCurrent: async () => true });
  assert.equal(receipt.retry, true);
  assert.match(receipt.text, /Guardados en tus hojas de TEC: 2.*No pude confirmar la copia/);
  assert.equal(writes, 1);
});
