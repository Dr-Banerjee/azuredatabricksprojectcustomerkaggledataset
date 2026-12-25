import { OrderForm } from "./components/OrderForm";
import { ReviewSearch } from "./components/ReviewSearch";
import { SimulatorPanel } from "./components/SimulatorPanel";
import "./App.css";

function App() {
  return (
    <main className="app">
      <header>
        <p className="eyebrow">Olist data platform · Phase 5 + 6</p>
        <h1>Live order events and review search</h1>
        <p>
          React form and simulator publish one JSON event per order to Azure
          Event Hubs. The review search queries Azure AI Search. Credentials
          stay in the backend.
        </p>
      </header>
      <div className="layout">
        <OrderForm />
        <SimulatorPanel />
      </div>
      <ReviewSearch />
    </main>
  );
}

export default App;
