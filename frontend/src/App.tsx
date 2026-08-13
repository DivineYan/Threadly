import { BrowserRouter, Routes, Route } from "react-router-dom";
import { Overview } from "./pages/Overview";
import { Jobs } from "./pages/Jobs";
import { Prompts } from "./pages/Prompts";
import { Analysis } from "./pages/Analysis";
import { Workflows, Triggers, Leaves, Settings } from "./pages/Placeholders";
import "./App.css";

export default function App() {
  return (
    <BrowserRouter>
      <Routes>
        <Route path="/" element={<Overview />} />
        <Route path="/jobs" element={<Jobs />} />
        <Route path="/workflows" element={<Workflows />} />
        <Route path="/prompts" element={<Prompts />} />
        <Route path="/analysis" element={<Analysis />} />
        <Route path="/triggers" element={<Triggers />} />
        <Route path="/leaves" element={<Leaves />} />
        <Route path="/settings" element={<Settings />} />
      </Routes>
    </BrowserRouter>
  );
}
