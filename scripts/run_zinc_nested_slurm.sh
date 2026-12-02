#!/usr/bin/env bash
#SBATCH --job-name=cumar-zinc-nested
#SBATCH --nodes=1
#SBATCH --ntasks=1
#SBATCH --cpus-per-task=16
#SBATCH --mem=128G
#SBATCH --time=2-00:00:00
#SBATCH --output=outputs/slurm_logs/%x-%j.out
#SBATCH --error=outputs/slurm_logs/%x-%j.err

# Adapt partition, memory, and time directives to your cluster.
set -Eeuo pipefail

repo_dir="${CUMAR_REPO_DIR:-${SLURM_SUBMIT_DIR:-$(pwd)}}"
cd "${repo_dir}"

export CUMAR_OUTPUT_BASE="${CUMAR_OUTPUT_BASE:-outputs}"
zinc_log_dir="${CUMAR_OUTPUT_BASE}/zinc_nested_run"
mkdir -p "${zinc_log_dir}" outputs/slurm_logs

exec 9> "${zinc_log_dir}/workflow.lock"
flock -n 9
rm -f "${zinc_log_dir}/workflow_exit_code.txt"
trap 'zinc_rc=$?; printf "%s\n" "$zinc_rc" > "${zinc_log_dir}/workflow_exit_code.txt"' EXIT

export PYTHONUNBUFFERED=1 OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1 NUMEXPR_NUM_THREADS=1 ARROW_NUM_THREADS=1
workers="${CUMAR_WORKERS:-${SLURM_CPUS_PER_TASK:-16}}"

printf 'START %s job=%s cpus=%s\n' "$(date --iso-8601=seconds)" "${SLURM_JOB_ID:-local}" "${workers}"
srun --cpu-bind=cores uv run --no-sync python scripts/run_zinc_nested_workflow.py \
    --production-only \
    --workers "${workers}" \
    --pipeline-config configs/pipeline_zinc_parent_51m.yaml \
    --nested-config configs/nested_subsets_zinc_50m.yaml
