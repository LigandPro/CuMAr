#!/usr/bin/env bash
#SBATCH --job-name=cumar
#SBATCH --partition=main
#SBATCH --nodes=1
#SBATCH --ntasks=1
#SBATCH --cpus-per-task=32
#SBATCH --mem=400G
#SBATCH --time=2-00:00:00
#SBATCH --output=outputs/slurm_logs/%x-%j.out
#SBATCH --error=outputs/slurm_logs/%x-%j.err

set -Eeuo pipefail

usage() {
    cat <<'EOF'
Usage:
  sbatch scripts/run_cumar_slurm.sh [CONFIG]

Examples:
  sbatch scripts/run_cumar_slurm.sh configs/pipeline_smoke.yaml

  sbatch \
    --job-name=cumar-51m \
    --cpus-per-task=96 \
    --mem=700G \
    --time=7-00:00:00 \
    scripts/run_cumar_slurm.sh configs/pipeline_zinc_parent_51m.yaml

Environment overrides:
  CUMAR_WORKERS=<n>      Worker count passed to `cumar run`.
                         Defaults to SLURM_CPUS_PER_TASK.
  CUMAR_PREFLIGHT=0      Skip `cumar preflight`.
EOF
}

if [[ "${1:-}" == "-h" || "${1:-}" == "--help" ]]; then
    usage
    exit 0
fi

if [[ -n "${CUMAR_REPO_DIR:-}" ]]; then
    repo_dir="${CUMAR_REPO_DIR}"
elif [[ -n "${SLURM_SUBMIT_DIR:-}" ]]; then
    repo_dir="${SLURM_SUBMIT_DIR}"
else
    script_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
    repo_dir="$(cd -- "${script_dir}/.." && pwd)"
fi
config="${1:-configs/pipeline_smoke.yaml}"
workers="${CUMAR_WORKERS:-${SLURM_CPUS_PER_TASK:-$(nproc)}}"
run_preflight="${CUMAR_PREFLIGHT:-1}"

mkdir -p outputs/slurm_logs

cd "${repo_dir}"

if [[ ! -f "${config}" ]]; then
    echo "Config not found: ${config}" >&2
    usage >&2
    exit 2
fi

# Avoid oversubscription from numerical libraries inside multiprocessing workers.
export OMP_NUM_THREADS="${OMP_NUM_THREADS:-1}"
export OPENBLAS_NUM_THREADS="${OPENBLAS_NUM_THREADS:-1}"
export MKL_NUM_THREADS="${MKL_NUM_THREADS:-1}"
export NUMEXPR_NUM_THREADS="${NUMEXPR_NUM_THREADS:-1}"
export ARROW_NUM_THREADS="${ARROW_NUM_THREADS:-1}"

echo "CuMAr Slurm run"
echo "  repo: ${repo_dir}"
echo "  config: ${config}"
echo "  job_id: ${SLURM_JOB_ID:-not-slurm}"
echo "  host: $(hostname)"
echo "  slurm_cpus_per_task: ${SLURM_CPUS_PER_TASK:-unset}"
echo "  workers: ${workers}"
echo "  nproc: $(nproc)"
taskset -pc $$ || true
echo

if [[ "${run_preflight}" != "0" ]]; then
    uv run cumar preflight --config "${config}"
fi

uv run cumar run --config "${config}" --workers "${workers}"
