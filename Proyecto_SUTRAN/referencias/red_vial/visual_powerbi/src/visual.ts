import "../style/visual.less";
import powerbi from "powerbi-visuals-api";
import { roads, boundary } from "./geometries";

type Coordinate = [number, number];
type Bounds = [number, number, number, number];
type Road = { route: string; lines: Coordinate[][] };

const longitudeScale = Math.cos(8 * Math.PI / 180);
const routeNames = [...new Set(roads.map(road => road.route))].sort((left, right) => left.localeCompare(right, "es"));
const mapBounds: Bounds = [Infinity, Infinity, -Infinity, -Infinity];

for (const line of [...boundary, ...roads.flatMap(road => road.lines)]) {
    for (const [longitude, latitude] of line) {
        mapBounds[0] = Math.min(mapBounds[0], longitude * longitudeScale);
        mapBounds[1] = Math.min(mapBounds[1], latitude);
        mapBounds[2] = Math.max(mapBounds[2], longitude * longitudeScale);
        mapBounds[3] = Math.max(mapBounds[3], latitude);
    }
}

export class Visual implements powerbi.extensibility.visual.IVisual {
    private readonly container = document.createElement("section");
    private readonly canvas = document.createElement("canvas");
    private readonly caption = document.createElement("p");
    private readonly route = document.createElement("select");
    private readonly root: HTMLElement;

    constructor(options: powerbi.extensibility.visual.VisualConstructorOptions) {
        this.root = options.element;
        this.container.className = "mtc-map";
        const heading = document.createElement("h1");
        heading.textContent = "Red Vial Nacional de La Libertad";
        const top = document.createElement("header");
        top.append(heading);

        const label = document.createElement("label");
        label.textContent = "Ruta ";
        this.route.setAttribute("aria-label", "Ruta nacional");
        this.route.add(new Option("Todas las rutas", ""));
        for (const name of routeNames) this.route.add(new Option(name, name));
        this.route.addEventListener("change", () => this.draw());
        label.append(this.route);
        top.append(label);

        this.canvas.setAttribute("role", "img");
        this.caption.className = "mtc-caption";
        const footer = document.createElement("footer");
        footer.textContent = "Fuente: MTC, Red Vial Nacional (diciembre de 2018). Límite departamental: IGN.";
        this.container.append(top, this.caption, this.canvas, footer);
        this.root.append(this.container);
    }

    public update(options: powerbi.extensibility.visual.VisualUpdateOptions): void {
        this.container.style.width = options.viewport.width + "px";
        this.container.style.height = options.viewport.height + "px";
        requestAnimationFrame(() => this.draw());
    }

    public getFormattingModel(): powerbi.visuals.FormattingModel {
        return { cards: [] };
    }

    private draw(): void {
        const context = this.canvas.getContext("2d");
        if (!context) return;
        const width = this.canvas.clientWidth;
        const height = this.canvas.clientHeight;
        if (width < 12 || height < 12) return;
        const dpr = window.devicePixelRatio || 1;
        this.canvas.width = Math.round(width * dpr);
        this.canvas.height = Math.round(height * dpr);
        context.setTransform(dpr, 0, 0, dpr, 0, 0);
        context.clearRect(0, 0, width, height);

        const [west, south, east, north] = mapBounds;
        const scale = Math.min((width - 36) / (east - west), (height - 30) / (north - south));
        const midX = (east + west) / 2;
        const midY = (north + south) / 2;
        const position = ([lon, lat]: Coordinate): Coordinate =>
            [width / 2 + (lon * longitudeScale - midX) * scale,
             height / 2 - (lat - midY) * scale];
        const path = (lines: Coordinate[][], close = false): void => {
            context.beginPath();
            for (const line of lines) {
                const [x, y] = position(line[0]);
                context.moveTo(x, y);
                for (let i = 1; i < line.length; i++) {
                    const [px, py] = position(line[i]);
                    context.lineTo(px, py);
                }
                if (close) context.closePath();
            }
        };

        path(boundary, true);
        context.fillStyle = "#e6efeb";
        context.fill("evenodd");
        context.strokeStyle = "#708b85";
        context.lineWidth = 1;
        context.stroke();

        const selected = this.route.value;
        const active: Road[] = selected ? roads.filter(road => road.route === selected) : roads;
        if (selected) {
            path(roads.flatMap(road => road.lines));
            context.strokeStyle = "#8da6b0";
            context.lineWidth = 1.2;
            context.stroke();
        }
        path(active.flatMap(road => road.lines));
        context.strokeStyle = selected ? "#a84b16" : "#145d80";
        context.lineWidth = selected ? 3.5 : 2;
        context.lineCap = "round";
        context.lineJoin = "round";
        context.stroke();

        this.caption.textContent = selected
            ? `${selected} · ${active.length} segmentos destacados`
            : `${routeNames.length} rutas nacionales · ${roads.length} segmentos`;
        this.canvas.setAttribute("aria-label", `Mapa de La Libertad. ${this.caption.textContent}`);
    }
}
