# Lệnh thường dùng của repo. Chạy `make help` để xem danh sách.
PORT   ?= 8765
LAB    ?= 05_supermart_flow/lab.py
TARGET ?= spark4
ARGS   ?=

.DEFAULT_GOAL := help
.PHONY: help web open lab lab-both image check

help: ## Liệt kê các lệnh
	@grep -E '^[a-z-]+:.*##' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  make %-9s %s\n", $$1, $$2}'
	@echo ""
	@echo "Biến: PORT=$(PORT) LAB=$(LAB) TARGET=$(TARGET) ARGS=<tham số lab>"

web: ## Chạy web trực quan tại http://localhost:$(PORT)/
	@cd visual && python3 serve.py $(PORT)

open: ## Mở web trong trình duyệt (macOS: open, Linux: xdg-open); chạy `make web` ở cửa sổ khác
	@(open http://localhost:$(PORT)/ 2>/dev/null || xdg-open http://localhost:$(PORT)/)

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
