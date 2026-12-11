# Lệnh thường dùng của repo. Chạy `make help` để xem danh sách.
PORT        ?= 4310
VISUAL_PORT ?= 8765
LAB         ?= 05_supermart_flow/lab.py
TARGET      ?= spark4
ARGS        ?=
EX          ?= 1
SITE_BASE   ?=

DOCFRAMES     := ../docframes
DOCFRAMES_URL := https://github.com/luuduccanh34/docframes.git

.DEFAULT_GOAL := help
.PHONY: help setup web open visual exercise solution lab lab-both image check site-check site-build

help: ## Liệt kê các lệnh
	@grep -E '^[a-z-]+:.*##' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  make %-11s %s\n", $$1, $$2}'
	@echo ""
	@echo "Biến: PORT=$(PORT) VISUAL_PORT=$(VISUAL_PORT) EX=$(EX) LAB=$(LAB) TARGET=$(TARGET) ARGS=<tham số lab>"

setup: ## Cài cuốn sổ, chỉ cần một lần (Node 22+; tự clone docframes vào cạnh repo này nếu chưa có)
	@command -v node >/dev/null || { echo "Thiếu Node. Cài bản 22 trở lên tại https://nodejs.org rồi chạy lại make setup."; exit 1; }
	@node -e 'if (+process.versions.node.split(".")[0] < 22) { console.error("Cần Node 22 trở lên, máy đang có " + process.version + "."); process.exit(1) }'
	@command -v corepack >/dev/null || { echo "Thiếu corepack. Chạy: npm install -g corepack"; exit 1; }
	@test -d $(DOCFRAMES) || git clone --depth 1 $(DOCFRAMES_URL) $(DOCFRAMES)
	@cd $(DOCFRAMES) && corepack pnpm install --frozen-lockfile
	@cd site && corepack pnpm install --frozen-lockfile
	@echo "Xong. Chạy: make web"

web: ## Mở cuốn sổ Spark tại http://localhost:4310/: toàn bộ docs, sơ đồ, flow 3D
	@test -d site/node_modules || $(MAKE) setup
	@cd site && corepack pnpm exec next dev --port $(PORT)

open: ## Mở cuốn sổ trong trình duyệt; chạy `make web` ở cửa sổ khác trước
	@(open http://localhost:$(PORT)/ 2>/dev/null || xdg-open http://localhost:$(PORT)/)

visual: ## Mở bộ mô phỏng bổ sung tại http://localhost:8765/ (chỉ cần Python)
	@cd visual && python3 serve.py $(VISUAL_PORT)

exercise: ## Kiểm tra một bài tập: make exercise EX=1 (bài 1 đến 7, cần Docker)
	@cd labs && f=$$(ls exercises/ex0$(EX)_*.py 2>/dev/null) || { echo "Không có bài $(EX). Các bài: 1 đến 7."; exit 1; }; ./run.sh $$f $(TARGET)

solution: ## Chạy lời giải của một bài tập: make solution EX=1
	@cd labs && f=$$(ls exercises/solutions/ex0$(EX)_*.py 2>/dev/null) || { echo "Không có bài $(EX). Các bài: 1 đến 7."; exit 1; }; ./run.sh $$f $(TARGET)

lab: ## Chạy một lab: make lab LAB=01_core_flow/lab.py TARGET=spark4|spark35
	@cd labs && ./run.sh $(LAB) $(TARGET) $(ARGS)

lab-both: ## Chạy lab trên cả 3.5 và 4.x rồi diff: make lab-both LAB=02_ansi_behavior/lab.py
	@cd labs && ./run.sh $(LAB) spark35 $(ARGS) > /tmp/spark-lab-35.txt; \
	 ./run.sh $(LAB) spark4 $(ARGS) > /tmp/spark-lab-4.txt; \
	 diff /tmp/spark-lab-35.txt /tmp/spark-lab-4.txt || true

image: ## Dựng image spark-lab có pandas, pyarrow, grpcio: make image VERSION=4.2.1
	@cd labs && ./build-image.sh $(or $(VERSION),4.2.1)

check: ## Kiểm tra link, cú pháp lab, tài nguyên web, lỗi chính tả đã biết
	@python3 scripts/check.py

site-check: ## Kiểm tra cuốn sổ: sơ đồ, flow, link, nguồn và kiểu TypeScript
	@cd site && corepack pnpm run check --strict && corepack pnpm typecheck

site-build: ## Xuất cuốn sổ thành trang tĩnh ở site/out; tắt make web trước. SITE_BASE=/spark khi đặt ở địa chỉ con
	@cd site && SITE_EXPORT=1 SITE_BASE=$(SITE_BASE) corepack pnpm build
