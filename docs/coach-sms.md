# SMS de TEC Coach

Este canal atiende preguntas de vendedores con cuenta activa y teléfono vinculado en Mis conexiones. El vendedor inicia cada intercambio con un SMS al número que ya usa para llamar a TEC Coach. El mismo número devuelve una respuesta breve sobre catálogo, presentaciones o ventas.

El canal usa la biblioteca de TEC. Las citas, fichas de clientes y cambios de cuenta se consultan desde la app. El identificador del SMS entrante permite rechazar duplicados. La aceptación de Twilio queda registrada con su identificador de salida. Para confirmar entrega, revisar el estado de ese identificador en Twilio.

Los vendedores pueden enviar una foto de la hoja 4 en 14 o una nota de voz por MMS. El servidor valida la firma, el vínculo del vendedor y el identificador del adjunto antes de descargarlo. Las notas se convierten a WAV para transcribirlas y la respuesta hablada se adjunta en MP3. El texto sigue llegando por SMS. La hoja se adjunta como JPEG y se puede volver a pedir con «Mándame la hoja».

El JPEG de 4 en 14 y su PDF usan la misma plantilla vertical del Programa de Regalos. Se conserva el encabezado azul, la cabecera del cliente y la distribución de cinco recuadros a la izquierda y cinco a la derecha, con asteriscos en los campos que necesitan revisión.

Cada captura se guarda en la hoja personal del vendedor. Solo se importan filas con nombre y teléfono legibles. Si ya seleccionó una hoja de Google, se copian los referidos nuevos a su pestaña de referidos y se reportan por separado los fallos de esa copia.

## Activación

1. Confirmar que el registro A2P del servicio de mensajería del número esté verificado. El registro de la línea terminada en 7201 se verificó el 9 de diciembre de 2026 con la vinculación mediante WhatsApp.
2. Activar `COACH_SMS_ENABLED=1` en el servidor existente, con la misma cuenta y línea Twilio que usa Mi Coach. Comprobar la salud del despliegue.
3. En la configuración de mensajería de esa línea, apuntar el método POST a `https://cmwf-crm-api.onrender.com/webhooks/coach/sms`. Registrar la URL y el método anteriores para poder restaurarlos. Revisar las respuestas a HELP y las bajas por STOP en el servicio de mensajería.
4. Desde el móvil de un vendedor vinculado, enviar «¿Qué le digo a un cliente cuando dice que está caro?». Confirmar que llega una sola respuesta identificada como TEC Coach, que el número emisor es el mismo y que Twilio informa la entrega.

## Vinculación directa por SMS

`COACH_SMS_LINK_ENABLED=1` habilita **Mis conexiones → Vincular por SMS** para cuentas activas. La aplicación muestra un código de un solo uso que vence a los diez minutos. El vendedor debe enviarlo desde el mismo número que escribió en su cuenta. El servidor confirma la vinculación dentro de TEC, sin responder al código. La primera consulta enviada voluntariamente es la que inicia la conversación.

La vinculación mediante WhatsApp sigue habilitando SMS hasta que el vendedor vincule un número por SMS o se desvincule de ese canal. **Desvincular SMS** revoca las respuestas de SMS para esa cuenta sin afectar WhatsApp ni las llamadas.

Antes de habilitar la vinculación directa, confirmar con Twilio cómo reflejar este método de verificación en el registro A2P aprobado. El registro actual describe la verificación por WhatsApp. Mantener el mismo número, servicio de mensajería y webhook de SMS.

## Texto para revisar antes de reenviar el registro

**Campaign description**

TEC Coach provides conversational support to active TEC sellers. Sellers link their mobile number in their own TEC account and can then text the existing TEC Coach number with a sales, presentation, or catalog question. TEC Coach replies to that individual question from the same number. This SMS program sends no promotional blasts, reminders, or subscription messages.

**How sellers consent**

Sellers open Mis conexiones in their TEC account and link their own mobile number. Phone linking verifies eligibility and does not initiate SMS. A seller chooses to start the SMS conversation by sending their question from that linked number to TEC Coach. The original inbound message documents consent to that direct reply. Every Coach reply identifies TEC Coach and explains how to stop receiving SMS by replying STOP. Message frequency depends on the questions the seller sends. Message and data rates may apply.

The public disclosure and seller instructions are at https://totalelitecoaching.com/coach/terminos/#sms and the SMS privacy notice is at https://totalelitecoaching.com/coach/privacidad/#sms. Verify both on the live site before submitting. Support by email is agustin@totalelitecoaching.com. Confirm whether Twilio handles HELP on this service before describing how the keyword is handled.

**Sample replies**

- TEC Coach: Si te dicen que está caro, pregúntales qué están comparando y vuelve a lo que querían resolver. Para dejar de recibir SMS, responde STOP.
- TEC Coach: Para revisar la garantía, dime el nombre y el modelo exacto del producto. Para dejar de recibir SMS, responde STOP.

English translations for review:

- TEC Coach: If they say it is expensive, ask what they are comparing it with and return to the problem they wanted to solve. To stop receiving SMS, reply STOP.
- TEC Coach: To check the warranty, tell me the exact product name and model. To stop receiving SMS, reply STOP.
