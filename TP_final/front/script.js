// URL de base du backend
const API_BASE = "http://localhost:5001";

let products = [];
let cart = [];

// ---------- Utilitaires UI ----------

function showMessage(text, type = "success") {
  const messageBox = document.getElementById("message-box");
  messageBox.innerHTML = "";
  if (!text) return;
  const div = document.createElement("div");
  div.className = `message ${type}`;
  div.innerText = text;
  messageBox.appendChild(div);
}

function formatPrice(value) {
  return value.toFixed(2).replace(".", ",") + " €";
}

// ---------- Récupération API ----------

async function fetchProducts() {
  try {
    const res = await fetch(`${API_BASE}/api/products`, { credentials: "include" });
    products = await res.json();
    renderProducts();
  } catch (err) {
    console.error(err);
    document.getElementById("products-container").innerText =
      "Erreur de chargement des produits.";
  }
}

async function fetchCart() {
  try {
    const res = await fetch(`${API_BASE}/api/cart`, { credentials: "include" });
    cart = await res.json();
    renderCart();
  } catch (err) {
    console.error(err);
    document.getElementById("cart-container").innerText =
      "Erreur de chargement du panier.";
  }
}

// ---------- Rendu du catalogue ----------

function renderProducts() {
  const container = document.getElementById("products-container");
  container.innerHTML = "";

  if (!products.length) {
    container.innerText = "Aucun produit disponible.";
    return;
  }

  products.forEach(p => {
    const card = document.createElement("div");
    card.className = "product-card";

    const header = document.createElement("div");
    header.className = "product-header";

    const left = document.createElement("div");
    const right = document.createElement("div");

    const name = document.createElement("div");
    name.className = "product-name";
    name.innerText = p.name;

    const category = document.createElement("div");
    category.className = "product-category";
    category.innerText = p.category || "";

    left.appendChild(name);
    left.appendChild(category);

    const price = document.createElement("div");
    price.innerText = formatPrice(p.price);

    const stock = document.createElement("div");
    stock.className = "stock";

    if (p.stock === 0) {
      stock.classList.add("low");
      stock.innerText = "Rupture de stock";
    } else if (p.stock <= 5) {
      stock.classList.add("low");
      stock.innerText = `Stock faible : ${p.stock}`;
    } else {
      stock.classList.add("ok");
      stock.innerText = `En stock : ${p.stock}`;
    }

    right.appendChild(price);
    right.appendChild(stock);

    header.appendChild(left);
    header.appendChild(right);

    const desc = document.createElement("p");
    desc.innerText = p.description || "";

    const form = document.createElement("div");
    const qtyInput = document.createElement("input");
    qtyInput.type = "number";
    qtyInput.min = 1;
    qtyInput.value = 1;
    qtyInput.style.width = "60px";

    const btnAdd = document.createElement("button");
    btnAdd.className = "btn btn-primary";
    btnAdd.innerText = "Ajouter au panier";

    if (p.stock === 0) btnAdd.disabled = true;

    btnAdd.addEventListener("click", () => {
      addToCart(p.id, parseInt(qtyInput.value, 10));
    });

    form.appendChild(qtyInput);
    form.appendChild(btnAdd);

    card.appendChild(header);
    card.appendChild(desc);
    card.appendChild(form);

    container.appendChild(card);
  });
}

// ---------- Rendu du panier ----------

function renderCart() {
  const cartContainer = document.getElementById("cart-container");
  const headerSummary = document.getElementById("header-summary");

  cartContainer.innerHTML = "";

  if (!cart.length) {
    cartContainer.innerText = "Votre panier est vide.";
    headerSummary.innerText = "Panier : 0 article";
    return;
  }

  let totalQty = 0;
  let totalAmount = 0;

  cart.forEach(item => {
    totalQty += item.quantity;
    totalAmount += item.price * item.quantity;

    const div = document.createElement("div");
    div.className = "cart-item";

    div.innerHTML = `
      <span>${item.name} x ${item.quantity}</span>
      <span>${formatPrice(item.price * item.quantity)}
        <button class="btn btn-danger" data-id="${item.product_id}">
          X
        </button>
      </span>
    `;

    cartContainer.appendChild(div);
  });

  const totalDiv = document.createElement("div");
  totalDiv.className = "cart-total";
  totalDiv.innerText = `Total : ${formatPrice(totalAmount)}`;
  cartContainer.appendChild(totalDiv);

  headerSummary.innerText = `Panier : ${totalQty} article(s) - ${formatPrice(totalAmount)}`;

  document.querySelectorAll(".cart-item button").forEach(btn => {
    btn.addEventListener("click", () => {
      removeFromCart(parseInt(btn.dataset.id));
    });
  });
}

// ---------- Actions panier ----------

async function addToCart(productId, quantity) {
  try {
    const res = await fetch(`${API_BASE}/api/cart`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      credentials: "include",
      body: JSON.stringify({ product_id: productId, quantity })
    });
    const data = await res.json();

    if (!res.ok) return showMessage(data.error, "error");

    cart = data.cart;
    renderCart();
    showMessage("Produit ajouté !");
  } catch (err) {
    console.error(err);
  }
}

async function removeFromCart(productId) {
  const res = await fetch(`${API_BASE}/api/cart/${productId}`, {
    method: "DELETE",
    credentials: "include"
  });
  const data = await res.json();
  cart = data.cart;
  renderCart();
  showMessage("Produit retiré !");
}

async function clearCart() {
  await fetch(`${API_BASE}/api/cart/clear`, {
    method: "POST",
    credentials: "include"
  });
  cart = [];
  renderCart();
  showMessage("Panier vidé !");
}

// ---------- Commande ----------

async function placeOrder() {
  if (!cart.length) return showMessage("Panier vide", "error");

  const customerId = document.getElementById("customer-id").value;
  const customerEmail = document.getElementById("customer-email").value;

  const body = {};
  if (customerId) body.customer_id = customerId;
  if (customerEmail) body.customer_email = customerEmail;

  const res = await fetch(`${API_BASE}/api/orders`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    credentials: "include",
    body: JSON.stringify(body)
  });

  const data = await res.json();

  if (!res.ok) return showMessage(data.error, "error");

  showMessage(`Commande validée ! ID : ${data.order.order_id}`);
  cart = [];
  renderCart();
  await fetchProducts();
}

// ---------- DOMContentLoaded INITIALISATION ----------

document.addEventListener("DOMContentLoaded", () => {
  const btnPlaceOrder = document.getElementById("btn-place-order");
  const btnClearCart = document.getElementById("btn-clear-cart");

  if (btnPlaceOrder) btnPlaceOrder.addEventListener("click", placeOrder);
  if (btnClearCart) btnClearCart.addEventListener("click", clearCart);

  fetchProducts();
  fetchCart();
});
