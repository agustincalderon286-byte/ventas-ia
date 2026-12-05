# Auditoría de costos de TEC y TEC Coach (5-dic-2026)

Revisión de solo lectura. Cifras en dólares estadounidenses (USD). Sin credenciales ni datos de clientes.

Cada cifra lleva su origen:
- **[Real]**: medida en el servidor (Render, últimos 30 días).
- **[Tarifa]**: precio oficial publicado por el proveedor (consultado el 5-dic-2026).
- **[Estimación]**: cálculo propio con supuestos escritos aquí.

**No hay cifras de factura.** No se pudieron leer facturas de OpenAI, MongoDB, Twilio, Google, Azure ni Render: no hay acceso a esos paneles desde aquí.

---

## 1. En palabras sencillas

- **Hoy cobramos $50 al mes ($500 al año).** Un vendedor con uso regular nos cuesta unos **$16.40 al mes** en servicios. Stripe se queda con **$2.10** de cada cobro. Quedan unos **$31.50 por vendedor (63%)**.
- **Lo que más cuesta es la voz.** La llamada en vivo con tu Coach cuesta unos **8 centavos por minuto**. Después vienen las demos grabadas cuando se transcriben en la nube (unos **42 centavos por demo** de 90 minutos) y el asistente que usa tus cuentas (con tope de **$5 al mes**).
- **Google Maps casi no pesa.** Con el límite que hoy tiene el Coach, cuesta **$0**: se queda dentro del uso gratis de Google. Si dejáramos pasar consultas pagadas, un vendedor regular costaría **$1.16** (el 2% de la membresía) y uno intensivo **$6.30** (el 13%).
- **Los gastos fijos son bajos:** de unos **$36 al mes** hoy a unos **$180 al mes** con 100 vendedores. Con 3 a 6 vendedores regulares se cubren.
- **El riesgo está en el vendedor intensivo.** Con muchas horas de voz al mes puede costar **$44** con todo incluido, y más de $50 si se pasa. Hoy no hay un tope de minutos de voz al mes.
- **Recomendación:** dejar **$50** con límites incluidos (por ejemplo, 120 minutos de voz al mes). Para quien use más, crear un plan **Pro de $99** o vender paquetes de minutos.

---

## 2. Tabla por vendedor al mes (USD)

Incluye la comisión de Stripe del plan mensual: 2.9% + 30¢ + 0.7% de Billing = **$2.10** [Tarifa].

| Concepto | Ligero | Regular | Intensivo |
|---|---|---|---|
| Página pública sola [Estimación] | $0.10 | $0.25 | $0.60 |
| App y Coach (IA, voz, demos, flyers, WhatsApp) [Estimación con tarifas] | $3.95 | $16.18 | $40.93 |
| Google Maps con el límite actual (dentro del uso gratis) | $0 | $0 | $0 |
| Google Maps si permitimos consultas pagadas [Tarifa] | $0.42 | $1.16 | $6.30 |
| **Todo incluido (Maps gratis)** | **$4.05** | **$16.43** | **$41.53** |
| + Stripe | $2.10 | $2.10 | $2.10 |
| **Total con cobro** | **$6.15** | **$18.53** | **$43.63** |
| Queda de $50 | $43.85 | $31.47 | $6.37 |
| Queda de $50 con Maps pagado | $43.43 | $30.31 | $0.07 |

### Supuestos de uso al mes [Estimación]

No hay registro de uso real por vendedor de voz, mensajes ni demos en la nube (ver sección 8).

| Uso | Ligero | Regular | Intensivo |
|---|---|---|---|
| Mensajes al Coach (chat normal) | 100 | 300 | 800 |
| Mensajes al asistente con tus cuentas | 20 | 80 | 250 (topado en $5) |
| Minutos de llamada en vivo (app o web) | 20 | 60 | 200 |
| Minutos por teléfono | 0 | 20 | 60 |
| Demos transcritas en la nube (90 min) | 2 | 8 | 20 |
| Mensajes de voz (grabar y escuchar) | 10 | 30 | 100 |
| Flyers / fotos de hoja | 2 / 1 | 8 / 4 | 30 / 12 |
| Búsquedas de lugares / cálculos de ruta | 10 / 10 | 30 / 20 | 150 / 150 |
| Avisos por WhatsApp (8 am y 9 pm) | 0 | 60 | 60 |
| Visitas a su página pública | ~200 | ~500 | ~1,200 |

---

## 3. Costo de cada acción [Tarifa → Estimación]

| Acción | Llamadas externas | Costo aprox. |
|---|---|---|
| Mensaje normal al Coach | 0–1 llamada a gpt-6-luna ($0.10 entrada / $0.50 salida por millón) | $0.002 |
| Mensaje al asistente con tus cuentas | 1 a 7 llamadas a gpt-6.2-sol ($2 / $10 por millón); hasta 14 si se corrige | $0.05 típico, $0.35 peor caso |
| Minuto de llamada en vivo | gpt-realtime-2.1 (audio: $32 entrada / $64 salida por millón; unos 600 tokens/min del vendedor y 1,200/min del Coach) | ~$0.08 |
| Minuto por teléfono | lo mismo + Twilio entrante $0.0085/min | ~$0.09 |
| Demo de 90 min en la nube | unas 15 transcripciones gpt-transcribe ($0.0045/min) + 1 informe | ~$0.42 |
| Demo con la Mac | solo el informe | ~$0.01 |
| Mensaje de voz | transcripción + voz de Azure ($15 por millón de caracteres) | ~$0.01 |
| Flyer | gpt-image-2, 1024x1536, calidad media ($0.041) + turno del asistente | ~$0.09 |
| Foto de hoja de referidos | gpt-6.2-sol con razonamiento medio | ~$0.04 |
| Búsqueda de lugares | 1 Places Text Search Pro ($32 por mil; 5,000 gratis al mes) | $0 dentro del cupo, $0.032 fuera |
| «¿A qué hora salgo?» | 1 a 6 Compute Routes Pro ($10 por mil; 5,000 gratis) | $0 dentro del cupo, ~$0.02 fuera |
| «Clientes más cercanos» | hasta 8 Compute Routes Pro | $0 dentro del cupo, ~$0.08 fuera |
| Aviso de WhatsApp | Twilio $0.005 + Meta (utilidad) $0.0034 | ~$0.008 |
| Tu día / Mi día | solo Google Calendar y Sheets (sin costo por llamada) | $0 |

---

## 4. Gastos fijos compartidos

| Servicio | Hoy | Con 25–50 vendedores | Con 100 vendedores | Origen |
|---|---|---|---|---|
| Render, servidor de la app | 0.5 CPU / 512 MB: $7 | 1 CPU / 2 GB: $25 | 2 CPU / 4 GB: $85 | Plan [Real], precio [Tarifa] |
| Render, plan del espacio de trabajo | ¿Hobby $0? (5 GB de tráfico incluidos) | Pro $25 (25 GB) | Pro $25 | Plan **no confirmado** |
| Tráfico del servidor | 12.8 GB/mes: ~$1.20 de excedente si el plan es Hobby | incluido | incluido | Tráfico [Real] |
| MongoDB Atlas | **no confirmado** (Flex $8–30) | Flex $30 / M10 $57 | M10 $57 | [Tarifa] |
| Números de Twilio (2) | $2.30 | $2.30 | $2.30 | [Tarifa] |
| Dominio | ~$1.50 | ~$1.50 | ~$1.50 | [Estimación] |
| Cuenta de desarrollador de Apple (para dar la app a vendedores) | $8.25 ($99 al año) | $8.25 | $8.25 | [Tarifa]; hoy la firma es de 7 días |
| Resend, R2, Zapier, Azure | dentro del uso gratis | revisar R2 y Azure | revisar | [Tarifa] |
| **Total fijo aproximado** | **~$36** | **~$92–119** | **~$179** | |

Datos reales del servidor `cmwf-crm-api` (últimos 30 días) [Real]:
- Unas 306,000 peticiones al mes.
- 12.8 GB de tráfico al mes.
- CPU casi en cero.
- **Memoria de hasta 445 MB de 512 MB (87%).** Hay que subir de plan antes de crecer. La memoria se llena primero con las llamadas de voz y los flyers.
- Este servidor también atiende el CRM de Chicago Metal Works y los audiolibros. Los gastos fijos son compartidos con esos proyectos.

---

## 5. Total y promedio por vendedor (mezcla supuesta: 50% ligero, 35% regular, 15% intensivo)

Costo variable promedio de la mezcla: **$14.00** por vendedor [Estimación].

| Vendedores activos | Costo total al mes | Promedio por vendedor | + Stripe | Queda de $50 |
|---|---|---|---|---|
| 10 | ~$176 | $17.60 | $19.70 | $30.30 |
| 25 | ~$442 | $17.68 | $19.79 | $30.21 |
| 50 | ~$819 | $16.39 | $18.49 | $31.51 |
| 100 | ~$1,580 | $15.79 | $17.89 | $32.10 |

Para cubrir los gastos fijos hacen falta de **1 a 6 vendedores regulares**, según el tamaño: cada uno deja $31.47.

### Cuándo se acaba lo gratis o hay que subir de plan

- **Render:** la memoria ya está al 87%. Conviene pasar a 2 GB ($25) antes de unos 10–15 vendedores con llamadas de voz.
- **Google Maps:**
  - Google regala 5,000 búsquedas de lugares y 5,000 rutas con tráfico al mes. Con la mezcla supuesta (38 búsquedas y 35 rutas por vendedor), eso alcanza para unos **130 vendedores**.
  - **El tope que hoy tiene el Coach es de 1,000 al mes, y se acaba con unos 26 vendedores.** Subirlo a unos 4,500 deja margen para otros proyectos de la misma cuenta de Google.
- **Azure (voz de Jorge):** 0.5 millones de caracteres gratis al mes. Con 30 mensajes de voz por vendedor alcanza para unos 25–30 vendedores.
- **Resend:** 3,000 correos al mes y 100 al día gratis.
- **Zapier:** 100 tareas gratis. Hasta el 5-ene-2027 las llamadas de MCP no cuentan; después, 1 tarea por llamada.

---

## 6. Google Maps dentro de la cuenta completa

- **Uso gratis:** por cada tipo de consulta, al mes y por cuenta de facturación de Google [Tarifa; Google lo da a entender, pero no lo dice con esas palabras]. Lo comparten todos los vendedores y cualquier otro proyecto que use la misma cuenta de facturación.
- **Pasar del uso gratis:** Places Text Search Pro $32 por mil y Compute Routes Pro (con tráfico) $10 por mil [Tarifa].

| Caso | Ligero | Regular | Intensivo |
|---|---|---|---|
| Límite actual del Coach (1,000 por tipo; se detiene antes de cobrar) | $0 (0%) | $0 (0%) | $0 (0%) |
| Si permitimos consultas pagadas | $0.42 (0.8% de $50) | $1.16 (2.3%) | $6.30 (12.6%) |

Con el límite actual, Maps nunca cobra: cuando se acaba el cupo, el Coach avisa que no está disponible.

---

## 7. Precio

- **Precio actual:** $50 al mes o $500 al año. El anual deja $1.53 al mes de comisión en lugar de $2.10.
- **Margen actual:**
  - Regular: unos $31.50 (63%).
  - Ligero: $43.85 (88%).
  - Intensivo: $6.37 (13%), y casi $0 si además pagara Maps.
- **Precio mínimo para cubrir costos del uso regular** (variable $16.43 + Stripe + su parte de lo fijo con 25 vendedores, $3.70): **unos $21 al mes**.
- **Precio recomendado para uso regular:** dejar **$50**. Deja margen para soporte, pruebas y para que un mes con más uso no meta pérdida.
- **Vendedores intensivos:**
  1. Incluir en los $50: **120 minutos de llamada en vivo al mes**, el asistente con tope de **$5**, **15 demos en la nube** (con la Mac, ilimitadas) y Maps dentro del cupo gratis.
  2. Para quien necesite más, un **plan Pro de $99** con 400 minutos de voz, o **paquetes de 100 minutos por $15**: cuestan unos $8 y dejan margen.
  3. Avisar en la app cuando se llegue al 80% de los minutos.
- **Por vendedor quedan:**
  - Regular: ~$31.50.
  - Mezcla: ~$30–32.
  - Con 100 vendedores: unos $3,200 al mes antes de sueldos, soporte y publicidad.

---

## 8. Riesgos encontrados en el código

1. **La voz no tiene tope de minutos al mes.** Solo hay 40 llamadas al día de hasta 15 minutos, contadas en la memoria del servidor (se reinician cada vez que publicamos). En teoría son 600 minutos al día, unos **$48 al día** por vendedor.
2. **La herramienta del plan de conversación** (gpt-6.2-sol) no descuenta del tope de $5.
3. **La transcripción de demos en la nube** no tiene tope de dinero: solo 90 minutos por demo.
4. **El chat público (Chef)** limita por un identificador que manda el navegador; un abuso puede cambiarlo. Además se limita por dirección IP.
5. **No se guardan los tokens** del chat normal, el informe de demo, los clasificadores ni los minutos de voz. Sin eso no se puede medir el uso real por vendedor.
6. **`gpt-image-2` se apaga el 10-feb-2027.** Su reemplazo, `gpt-image-2.6-flare`, todavía no tiene precio por imagen publicado. Ya se puede cambiar con `COACH_FLYER_IMAGE_MODEL`, sin publicar código.
7. **El servidor está al 87% de memoria.**

---

## 9. Datos que faltan y que podrían cambiar el precio recomendado

1. **Minutos reales de voz por vendedor:** es lo que más cambia el costo. Están en el panel de uso de OpenAI.
2. **Factura de MongoDB Atlas** y su plan.
3. **Plan del espacio de trabajo de Render** (Hobby o Pro) y su factura.
4. **Facturas de Twilio, Azure y Google Cloud** (Maps).
5. **La mezcla real** de vendedores ligeros, regulares e intensivos.
6. **Cuánto ocupan los audiolibros en R2.** No es costo de TEC Coach, pero comparte cuentas.
7. **Si los gastos fijos se reparten con Chicago Metal Works y Audiolibros.** Si sí, a TEC Coach le toca menos.

---

## Fuentes (tarifas oficiales, consultadas el 5-dic-2026)
- OpenAI: https://developers.openai.com/api/docs/pricing · https://developers.openai.com/api/docs/guides/realtime-costs · https://developers.openai.com/api/docs/guides/image-generation · https://developers.openai.com/api/docs/deprecations
- Google Maps: https://developers.google.com/maps/billing-and-pricing/pricing · https://developers.google.com/maps/documentation/routes/usage-and-billing
- Render: https://render.com/pricing · https://render.com/docs/compute-plans-update
- MongoDB: https://www.mongodb.com/pricing
- Twilio: https://www.twilio.com/en-us/voice/pricing/us · https://www.twilio.com/en-us/sms/pricing/us · https://www.twilio.com/en-us/whatsapp/pricing
- Azure Speech: https://azure.microsoft.com/en-us/pricing/details/cognitive-services/speech-services/
- Stripe: https://stripe.com/pricing
- Cloudflare R2: https://developers.cloudflare.com/r2/pricing/
- Resend: https://resend.com/pricing
- Zapier: https://zapier.com/pricing · https://docs.zapier.com/mcp/overview/usage
