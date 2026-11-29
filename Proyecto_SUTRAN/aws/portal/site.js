const form = document.querySelector('#upload');
const statusOutput = document.querySelector('#status');
const button = document.querySelector('#submit');
const maxBytes = 2 * 1024 * 1024;
const delay = ms => new Promise(resolve => setTimeout(resolve, ms));

function show(message, error = false) {
  statusOutput.textContent = message;
  statusOutput.className = error ? 'error' : '';
}

async function api(path, options) {
  const response = await fetch(path, options);
  const result = await response.json();
  if (!response.ok) throw new Error(result.error || 'AWS no pudo completar la solicitud.');
  return result;
}

form.addEventListener('submit', async event => {
  event.preventDefault();
  const file = document.querySelector('#file').files[0];
  if (!file?.name.toLowerCase().endsWith('.csv') || file.size > maxBytes) {
    show('Selecciona un archivo CSV de hasta 2 MB.', true);
    return;
  }
  const headers = {'X-Demo-Code': document.querySelector('#code').value.trim()};
  button.disabled = true;
  show('Subiendo archivo…');
  try {
    const result = await api('/api/upload', {
      method: 'POST',
      headers: {...headers, 'Content-Type': 'application/octet-stream'},
      body: file
    });
    show('Archivo recibido. Esperando a que se inicie Glue.');
    for (let attempt = 0; attempt < 72; attempt++) {
      await delay(10000);
      const {state} = await api('/api/status/' + result.ticket, {headers});
      if (state === 'SUCCEEDED') {
        show('Procesamiento completado. Con SUTRAN_DirectQuery abierto, el informe se actualiza solo en su siguiente ciclo.');
        return;
      }
      if (['FAILED', 'TIMEOUT', 'STOPPED', 'ERROR', 'EXPIRED'].includes(state)) {
        throw new Error('Glue terminó con estado ' + state + '. Comunícaselo al equipo.');
      }
      if (state !== 'PENDING') show('Glue está procesando el lote.');
    }
    show('El archivo se recibió. Consulta el estado con el equipo si la ejecución sigue pendiente.');
  } catch (error) {
    show(error instanceof SyntaxError ? 'La página no pudo consultar el estado.' : error.message, true);
  } finally {
    button.disabled = false;
  }
});
