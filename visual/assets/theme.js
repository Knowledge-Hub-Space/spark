/* Chế độ sáng/tối: đọc lựa chọn đã lưu, nếu chưa có thì theo hệ điều hành. Nạp ở <head> để không nháy màu.
   index.html gọi sparkTheme.toggle(); trang nhúng nhận theme qua postMessage hoặc sự kiện storage. */
(function () {
  var K = 'spark-theme', root = document.documentElement;
  function stored() { try { return localStorage.getItem(K); } catch (e) { return null; } }
  function initial() {
    var s = stored();
    if (s === 'light' || s === 'dark') return s;
    return window.matchMedia && matchMedia('(prefers-color-scheme: light)').matches ? 'light' : 'dark';
  }
  function apply(t) { root.setAttribute('data-theme', t); document.dispatchEvent(new CustomEvent('themechange', {detail: t})); }
  function push(t) {
    document.querySelectorAll('iframe').forEach(function (f) { try { f.contentWindow.postMessage({sparkTheme: t}, '*'); } catch (e) {} });
  }
  window.sparkTheme = {
    get: function () { return root.getAttribute('data-theme') || 'dark'; },
    set: function (t) { try { localStorage.setItem(K, t); } catch (e) {} apply(t); push(t); },
    toggle: function () { this.set(this.get() === 'light' ? 'dark' : 'light'); },
    push: function () { push(this.get()); }
  };
  apply(initial());
  addEventListener('message', function (e) { if (e.data && (e.data.sparkTheme === 'light' || e.data.sparkTheme === 'dark')) apply(e.data.sparkTheme); });
  addEventListener('storage', function (e) { if (e.key === K && (e.newValue === 'light' || e.newValue === 'dark')) apply(e.newValue); });
})();
