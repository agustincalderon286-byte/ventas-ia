import { calculateOrder, defaultPaymentCount, installmentRate, installmentRates, paymentsForBalance } from '../public/coach/order-calculator.js';

const confirmation = 'RoyalOne confirma los pagos finales.';
const money = new Intl.NumberFormat('en-US', { style: 'currency', currency: 'USD' });
const fold = value => String(value || '').normalize('NFD').replace(/\p{M}/gu, '').toLowerCase();
const termWords = 'dos tres cuatro cinco seis siete ocho nueve diez once doce trece catorce quince dieciseis diecisiete dieciocho diecinueve veinte veintiuno veintidos veintitres veinticuatro veinticinco veintiseis veintisiete veintiocho veintinueve'.split(' ');
const term = new RegExp('\\b(\\d{1,3}|' + termWords.join('|') + ')\\s+(?:pagos?|cuotas?|mes(?:es)?)\\b', 'g');
const installmentQuestion = /\b(?:mensualidad(?:es)?|(?:pago|cuota)s? mensual(?:es)?|financia(?:miento|r|do|da)|al mes)\b|\b(?:a|en)\s+(?:\d+|\w+)\s+(?:pagos|cuotas)\b/;
const moneyPattern = '\\$?\\s*((?:\\d{1,3}(?:,\\d{3})+|\\d+)(?:\\.\\d{1,2})?)(?!\\d|[,.]\\d)';
const namedAmount = (text, label) => {
  const match = new RegExp('\\b(?:' + label + ')\\s*(?:de\\s+|es\\s+|:\\s*)?'+moneyPattern).exec(text)
    || new RegExp(moneyPattern+'\\s*(?:dolares?\\s+)?(?:de\\s+)?(?:'+label+')\\b').exec(text);
  return match ? Number(match[1].replaceAll(',', '')) : null;
};

export const COACH_FINANCING_RULE = 'Cuando pidan mensualidades o pagos de un producto, sí da una estimación si hay un saldo o un precio de catálogo identificado. '
  + 'Usa 24 pagos como estándar si el vendedor no eligió plazo. Si te dan el saldo a financiar, úsalo directamente. '
  + 'Si solo tienes precio base, suma 10% de impuesto y 5% de envío estimados y resta los anticipos y descuentos que te dieron. '
  + 'La mensualidad es el saldo a financiar multiplicado por el factor del plazo; el factor de cuota no se presenta como tasa de interés. '
  + 'Usa esta tabla de porcentajes por cuota: ' + Object.entries(installmentRates).map(([count, rate]) => count + '=' + (rate / 100).toFixed(2) + '%').join(', ') + '. '
  + 'Nombra el plazo y el pago mensual estimado. Aclara siempre: «'+confirmation+'» Si solo falta el monto o modelo, pídelo. Nunca prometas aprobación y nunca inventes tasas de interés.';

export function isFinancingQuestion(text) {
  return installmentQuestion.test(fold(text));
}

export function coachFinancingReply(question, { catalog = () => ({}), activeOrder } = {}) {
  const text = fold(question);
  if (!installmentQuestion.test(text)) return '';
  if (/\b(?:western union|moneygram|mi factura|mi cuenta|pagar mi|pagar la cuenta|vencimiento|pago automatico)\b/.test(text)) return '';
  if (/\b(?:mxn|pesos|eur|euros|cad)\b/.test(text)) return 'La tabla de TEC estima pagos en dólares estadounidenses. '+confirmation;
  const terms = [...text.matchAll(term)].filter(match => !match[0].endsWith('mes') && !match[0].endsWith('meses') || /\b(?:a|en|plazo de)\s*$/.test(text.slice(0, match.index)));
  const amounts = [...new Set(terms.map(match => /^\d/.test(match[1]) ? Number(match[1]) : termWords.indexOf(match[1]) + 2))];
  if (amounts.some(count => installmentRate(count) === null)) return 'La tabla de TEC permite estimar de 2 a 29 pagos mensuales. ¿Qué plazo quieres usar? '+confirmation;

  const balance = namedAmount(text, 'saldo(?:\s+(?:a financiar|financiado|final|pendiente))?|monto a financiar|financiar');
  const down = namedAmount(text, 'anticipo|enganche');
  const discount = namedAmount(text, 'descuento');
  const discountPercent = /(?:\bdescuento\s+(?:de\s+)?(\d+(?:\.\d{1,2})?)\s*%|(\d+(?:\.\d{1,2})?)\s*%\s+(?:de\s+)?descuento)/.exec(text);
  const base = namedAmount(text, 'precio(?:\s+base)?|base|cuesta|producto de')
    ?? (down === null && discount === null ? namedAmount(text, 'mensualidad(?:\s+estimada)?(?:\s+(?:de|para))?|pago mensual(?:\s+(?:de|para))?|cuota mensual(?:\s+(?:de|para))?') : null);
  const source = balance === null && base === null ? catalog(question) : {};
  const priceRecords = (source.records || []).filter(record => record.kind === 'price');
  if (source.status === 'ambiguous_price') return 'El catálogo tiene precios distintos para ese modelo. Confirma el precio base con la oficina y te estimo el pago. '+confirmation;
  if (priceRecords.length > 1 && !source.productList) {
    const names = [...new Set(priceRecords.map(record => record.title))].slice(0, 3);
    return '¿Qué modelo quieres financiar? Encontré '+names.join(', ')+'. '+confirmation;
  }

  const estimates = [];
  const addBalance = (amount, name, counts) => {
    for (const count of counts) {
      const payment = paymentsForBalance(Math.round(amount * 100), count);
      if (!payment) continue;
      const factor = (installmentRate(count) / 100).toFixed(2);
      estimates.push(name + 'Con ' + money.format(amount) + ' de saldo a financiar, serían ' + count + ' pagos mensuales estimados de ' + money.format(payment.monthly) + ' cada uno (' + factor + '% del saldo).');
    }
  };
  const counts = amounts.length ? amounts : [defaultPaymentCount];
  let hasBaseEstimate = false;
  const addBase = (amount, name) => {
    const result = calculateOrder({ products: [{ basePrice: amount, down: down ?? 0,
      descFixed: discountPercent ? 0 : discount ?? 0, descPercent: discountPercent?.[1] || discountPercent?.[2] || 0 }] });
    if (!result.valid) return;
    const label = name ? name + ' tiene un precio base de ' + money.format(amount) + '. ' : '';
    addBalance(result.summary.balanceFinal, label, counts);
    hasBaseEstimate = true;
  };

  if (balance !== null) {
    addBalance(balance, '', counts);
  } else if (base !== null) {
    addBase(base, '');
  } else if (priceRecords.length) {
    const products = priceRecords.map(record => ({ name: record.title, base: Number(JSON.parse(record.text).Precio) }));
    const packageRequested = /\b(?:paquete|juntos|combinados|total de los)\b/.test(text);
    if (products.length > 1 && !packageRequested && (down !== null || discount !== null)) {
      return '¿Aplico el anticipo o descuento al paquete completo o a un producto en particular? '+confirmation;
    }
    if (products.length > 1 && packageRequested) {
      addBase(products.reduce((sum, product) => sum + product.base, 0), 'El paquete');
    } else {
      for (const product of products) addBase(product.base, product.name);
    }
  } else if (Number.isFinite(activeOrder?.balanceFinal) && !source.candidates?.length && /\b(?:este pedido|ese pedido|calculadora|este saldo|ese saldo|si lo|y a \d+)\b/.test(text)) {
    addBalance(activeOrder.balanceFinal, '', amounts.length ? amounts : [installmentRate(activeOrder.paymentCount) ? activeOrder.paymentCount : defaultPaymentCount]);
  }
  if (!estimates.length && (base !== null || priceRecords.length)) return 'Revisa el precio, el anticipo y los descuentos para poder estimar la mensualidad. '+confirmation;
  if (!estimates.length) return '';
  const costs = hasBaseEstimate ? ' El saldo incluye 10% de impuesto y 5% de envío estimados.' : '';
  return estimates.join(' ') + costs + ' ' + confirmation;
}
