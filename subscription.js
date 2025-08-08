// subscription.js

const openProtocol = require("node-open-protocol");
const { lastTighteningValues, properties } = require("./config");
const { publishToolUpdate } = require("./mqttClient");
const { requestCycleData } = require("./cycles");

let toolClients = {};

/**
 * Función para suscribirse a una herramienta y gestionar reconexión automática
 * @param {{ ip: string, port: number, name: string }} tool
 */
async function subscribeToTool(tool) {
  const { ip, port, name } = tool;

  // Si ya hay cliente, no hacemos nada
  if (toolClients[name]) {
    console.log(`La herramienta ${name} ya tiene una conexión activa.`);
    return;
  }

  console.log(`\nConectando al controlador en ${ip}:${port}...`);

  const op = openProtocol.createClient(port, ip, () => {
    op.isConnected = true;
    console.log(`✅ Conectado (Open Protocol) a ${name}!`);
    publishToolUpdate(name, { Connectivity: "true" });
  });

  // Flag para diferenciar cierres voluntarios de desconexiones
  op.isUnsubscribed = false;
  toolClients[name] = op;

  // --- Lógica de reconexión ---
  function handleDisconnect(eventName) {
    console.log(`🔌 Evento '${eventName}' para ${name}.`);
    delete toolClients[name];
    publishToolUpdate(name, { Connectivity: "false" });

    if (!op.isUnsubscribed) {
      console.log(`Reintentando conexión de ${name} en 500 ms...`);
      setTimeout(() => subscribeToTool(tool), 500);
    } else {
      console.log(`Cierre voluntario de ${name}, no se reconectará.`);
    }
  }

  op.on("error", (err) => {
    console.error(`❌ [${name}] Error en Open Protocol:`, err.message);
    handleDisconnect("error");
  });
  op.on("close", () => handleDisconnect("close"));
  op.on("end",   () => handleDisconnect("end"));

  try {
    // Suscripción al mid "lastTightening"
    console.log(`📡 [${name}] Suscribiéndose a lastTightening...`);
    await op.subscribe("lastTightening");

    // Inicializar valores
    lastTighteningValues[name] = {};
    properties.forEach(prop => {
      lastTighteningValues[name][prop.name] = prop.defaultValue;
    });

    op.on("lastTightening", (data) => {
      if (data && data.payload) {
        const payload = data.payload;
        properties.forEach(prop => {
          if (payload.hasOwnProperty(prop.name)) {
            lastTighteningValues[name][prop.name] = payload[prop.name];
          }
        });
        if (Array.isArray(payload.tighteningErrorStatus)) {
          const triggerStatus = payload.tighteningErrorStatus.includes("Trigger lost")
            ? "Trigger lost"
            : "Trigger Okay";
          lastTighteningValues[name].triggerStatus = triggerStatus;
        }
        publishToolUpdate(name, lastTighteningValues[name]);
        requestCycleData(tool);
      }
    });

    // Suscripciones adicionales a relayFunction
    console.log(`📡 [${name}] Suscribiéndose a relayFunction (reverse)...`);
    await op.subscribe("relayFunction", { revision: 1, payload: "022" });
    console.log(`📡 [${name}] Suscribiéndose a relayFunction (running)...`);
    await op.subscribe("relayFunction", { revision: 1, payload: "026" });

    op.on("relayFunction", (data) => {
      if (data && data.payload) {
        let update = { relayPayload: data.payload };
        switch (data.payload) {
          case "01026020":
            update.relayStatus = "Motor Detenido";
            break;
          case "01026021":
            update.relayStatus = "Motor Funcionando";
            break;
          case "01022020":
            update.relayStatus = "Selector de Giro en Sentido Horario";
            break;
          case "01022021":
            update.relayStatus = "Reversa Seleccionada";
            break;
          default:
            update.relayStatus = data.payload;
        }
        publishToolUpdate(name, update);
      }
    });

    // Publicación periódica de conectividad
    const connectivityInterval = setInterval(() => {
      const state = op.isConnected ? "true" : "false";
      publishToolUpdate(name, { Connectivity: state });
      console.log(`🔔 [${name}] Estado de conectividad: "${state}"`);
    }, 30000);
    op.connectivityInterval = connectivityInterval;

    console.log(`✅ [${name}] Suscripción inicial exitosa.`);
  } catch (err) {
    console.error(`❌ [${name}] Error en la suscripción inicial:`, err);
    // Forzamos cierre para activar reconexión
    op.close();
  }
}

/**
 * Desuscribe y cierra la conexión de una herramienta (voluntario)
 * @param {string} toolName
 * @returns {Promise<void>}
 */
function unsubscribeTool(toolName) {
  const client = toolClients[toolName];
  if (!client) {
    console.warn(`⚠️ No hay conexión activa para ${toolName}.`);
    return Promise.resolve();
  }

  return new Promise((resolve) => {
    client.isUnsubscribed = true;
    clearInterval(client.connectivityInterval);
    client.removeAllListeners();

    if (typeof client.close === "function") {
      client.close(() => {
        console.log(`✅ Conexión voluntaria cerrada para ${toolName}.`);
        delete toolClients[toolName];
        resolve();
      });
    } else {
      client.close();
      console.log(`✅ Conexión voluntaria cerrada (sin callback) para ${toolName}.`);
      delete toolClients[toolName];
      resolve();
    }

    // Timeout de seguridad
    setTimeout(() => {
      if (toolClients[toolName]) {
        console.warn(`⏱️ Timeout al cerrar ${toolName}, limpiando de todos modos.`);
        delete toolClients[toolName];
      }
      resolve();
    }, 5000);
  });
}

module.exports = {
  subscribeToTool,
  unsubscribeTool,
  toolClients
};
