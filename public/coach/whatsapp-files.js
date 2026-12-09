(() => {
  'use strict';
  const labels = ['Nombre', 'Teléfono', 'Dirección', 'Ciudad', 'Relación'];
  const xml = value => value.replace(/[&<>"]/g, char => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' })[char]);
  const ziplessExcel = rows => '<?xml version="1.0" encoding="UTF-8"?><?mso-application progid="Excel.Sheet"?>' +
    '<Workbook xmlns="urn:schemas-microsoft-com:office:spreadsheet" xmlns:ss="urn:schemas-microsoft-com:office:spreadsheet">' +
    '<Worksheet ss:Name="Contactos"><Table>' + rows.map(row => '<Row>' + row.map(cell =>
      '<Cell><Data ss:Type="String">' + xml(cell) + '</Data></Cell>').join('') + '</Row>').join('') + '</Table></Worksheet></Workbook>';
  const csv = rows => '\uFEFF' + rows.map(row => row.map(value => {
    const safe = /^\s*[=+@\-＝＋＠－]/u.test(value) ? "'" + value : value;
    return '"' + safe.replace(/"/g, '""') + '"';
  }).join(',')).join('\r\n') + '\r\n';

  function download(content, mime, filename) {
    const url = URL.createObjectURL(new Blob([content], { type: mime }));
    const a = document.createElement('a');
    a.href = url;
    a.download = filename;
    document.body.append(a);
    a.click();
    a.remove();
    setTimeout(() => URL.revokeObjectURL(url), 2000);
  }

  function printRows(rows) {
    const target = document.getElementById('print-output');
    const table = document.createElement('table');
    rows.forEach((row, index) => {
      const line = table.insertRow();
      for (const value of row) {
        const cell = document.createElement(index ? 'td' : 'th');
        cell.textContent = value;
        line.append(cell);
      }
    });
    target.replaceChildren(table);
    window.print();
  }

  const contacts = document.getElementById('contact-review');
  if (contacts) {
    const confirmed = document.getElementById('contact-confirm');
    const status = contacts.querySelector('[data-status]');
    contacts.addEventListener('submit', event => event.preventDefault());
    contacts.addEventListener('input', event => {
      if (event.target !== confirmed) confirmed.checked = false;
    });
    contacts.querySelectorAll('[data-export]').forEach(button => button.addEventListener('click', async () => {
      if (!confirmed.checked) {
        status.textContent = 'Confirma que revisaste las filas antes de exportarlas.';
        confirmed.focus();
        return;
      }
      const edits = Array.from(contacts.querySelectorAll('[data-row]'), row => ({
        exclude: row.querySelector('[data-exclude]').checked,
        cells: Array.from(row.querySelectorAll('[data-cell]'), field => field.value.trim())
      }));
      const rows = edits.filter(row => !row.exclude).map(row => row.cells)
        .filter(row => row[0] || row[1]);
      if (button.dataset.export === 'save') {
        button.disabled = true;
        try {
          const reply = await fetch(location.pathname, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ rows: edits }) });
          const result = await reply.json().catch(() => ({}));
          status.textContent = reply.ok ? 'Guardé esta revisión. Podrás abrirla otra vez desde WhatsApp.' : result.error || 'No pude guardar la revisión. Comprueba tu acceso a TEC.';
        } catch { status.textContent = 'No pude guardar la revisión. Comprueba tu conexión.'; }
        finally { button.disabled = false; }
        return;
      }
      if (!rows.length) { status.textContent = 'No hay filas para exportar.'; return; }
      if (rows.some(row => row[1] && !/^(?:\+?[\d(). -]+)$/.test(row[1]))) {
        status.textContent = 'Revisa los teléfonos marcados antes de exportar.';
        return;
      }
      rows.unshift(labels);
      status.textContent = '';
      if (button.dataset.export === 'csv') download(csv(rows), 'text/csv;charset=utf-8', 'TEC-contactos.csv');
      else if (button.dataset.export === 'excel') download(ziplessExcel(rows), 'application/xml', 'TEC-contactos-Excel.xml');
      else printRows(rows);
    }));
  }

  const upload = document.getElementById('audio-upload');
  if (upload) upload.addEventListener('submit', async event => {
    event.preventDefault();
    const file = upload.querySelector('input[type=file]').files[0];
    const status = upload.querySelector('[data-status]');
    if (!file || file.size > 7 * 1024 * 1024) { status.textContent = 'Selecciona un archivo de hasta 7 MB.'; return; }
    const mime = { mp3: 'audio/mpeg', m4a: 'audio/mp4', wav: 'audio/wav', webm: 'audio/webm', ogg: 'audio/ogg' }[file.name.split('.').pop().toLowerCase()];
    if (!mime) { status.textContent = 'Usa MP3, M4A, WAV, WebM u OGG.'; return; }
    const button = upload.querySelector('button');
    button.disabled = true;
    status.textContent = 'Subiendo grabación…';
    try {
      const reply = await fetch(location.pathname, {
        method: 'POST', body: file, headers: { 'Content-Type': mime, 'X-TEC-Audio-Permission': 'yes' }
      });
      const result = await reply.json().catch(() => ({}));
      if (!reply.ok || !/^\/coach\/whatsapp\/revisar\/[a-f0-9]{64}$/.test(result.review || ''))
        throw Error(result.error || 'No pude subir la grabación.');
      const link = document.createElement('a');
      link.href = result.review;
      link.textContent = 'Abrir mi borrador';
      status.replaceChildren('Recibimos el audio. Te avisaremos en WhatsApp cuando esté listo. ', link);
      upload.querySelector('input[type=file]').value = '';
    } catch (error) {
      status.textContent = error.message;
      button.disabled = false;
    }
  });
  document.getElementById('demo-download')?.addEventListener('click', () => {
    const parts = ['transcript', 'summary', 'steps', 'referrals'].map(key => document.getElementById('demo-' + key).value.trim());
    download(['Transcripción', parts[0], 'Resumen', parts[1], 'Próximos pasos', parts[2], 'Posibles referidos', parts[3]].join('\n\n'), 'text/plain;charset=utf-8', 'TEC-borrador-demo.txt');
  });
})();
